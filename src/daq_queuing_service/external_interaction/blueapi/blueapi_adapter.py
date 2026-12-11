import asyncio
from dataclasses import dataclass
from typing import Generic, TypeVar

from blueapi.client import BlueapiRestClient
from blueapi.client.event_bus import OnAnyEvent
from blueapi.client.rest import (
    BlueskyRemoteControlError,
    InvalidParametersError,
    ServiceUnavailableError,
    UnauthorisedAccessError,
    UnknownPlanError,
)
from blueapi.service.model import TaskRequest
from blueapi.worker import TaskStatus, WorkerEvent, WorkerState

from daq_queuing_service.external_interaction.blueapi.token_source import UDCTokenSource
from daq_queuing_service.log import LOGGER

T = TypeVar("T")
E = TypeVar("E", bound=Exception)


@dataclass(frozen=True)
class BlueapiResult(Generic[T, E]):
    value: T | None = None
    error: E | None = None

    def __post_init__(self):
        if (self.value is None) == (self.error is None):
            raise ValueError("Exactly one of value or error must be set")


class BlueapiClientAdapter:
    def __init__(
        self,
        client: BlueapiRestClient,
    ):
        self._client = client

    async def get_state(self) -> BlueapiResult[WorkerState, ServiceUnavailableError]:
        try:
            state = await asyncio.to_thread(self._client.get_state)
            return BlueapiResult(value=state)
        except ServiceUnavailableError as e:
            LOGGER.error(f"Lost connection to blueapi: {e}")
            return BlueapiResult(error=e)

    async def run_task(
        self,
        task_request: TaskRequest,
        fedid: str | None = None,
        on_event: OnAnyEvent | None = None,
    ) -> BlueapiResult[
        TaskStatus,
        BlueskyRemoteControlError
        | InvalidParametersError
        | UnknownPlanError
        | ServiceUnavailableError
        | UnauthorisedAccessError,
    ]:
        #  Waiting on https://github.com/DiamondLightSource/blueapi/pull/1553
        self._client.session_manager = UDCTokenSource(fedid_to_impersonate=fedid)  # type: ignore

        # https://github.com/DiamondLightSource/blueapi/issues/1833 should clean this up
        blocking_iterator = iter(self._client.run_blocking(task_request))
        try:
            while True:
                event = await asyncio.to_thread(next, blocking_iterator, None)
                if event is None:
                    raise BlueskyRemoteControlError(
                        "Connection closed before plan completed."
                    )
                if on_event:
                    on_event(event)

                if isinstance(event, WorkerEvent) and event.is_complete():
                    assert event.task_status
                    return BlueapiResult(value=event.task_status)

        except (
            BlueskyRemoteControlError,
            InvalidParametersError,
            UnknownPlanError,
            ServiceUnavailableError,
            UnauthorisedAccessError,
        ) as e:
            LOGGER.exception(e)
            return BlueapiResult(error=e)
