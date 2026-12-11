from collections.abc import Iterable
from unittest.mock import MagicMock, call

import pytest
from blueapi.client import BlueapiRestClient
from blueapi.client.rest import (
    BlueskyRemoteControlError,
    InvalidParametersError,
    ServiceUnavailableError,
    UnknownPlanError,
)
from blueapi.core.bluesky_types import DataEvent
from blueapi.service.model import TaskRequest
from blueapi.worker import ProgressEvent, TaskStatus, WorkerEvent, WorkerState
from blueapi.worker.event import TaskResult

from daq_queuing_service.external_interaction.blueapi.blueapi_adapter import (
    BlueapiClientAdapter,
    BlueapiResult,
)
from daq_queuing_service.external_interaction.blueapi.token_source import UDCTokenSource


async def test_blueapi_adapter_get_state_returns_blueapi_response_with_state():
    blueapi_client = BlueapiRestClient()
    blueapi_client.get_state = MagicMock(return_value=WorkerState.PANICKED)
    blueapi_adapter = BlueapiClientAdapter(client=blueapi_client)
    result = await blueapi_adapter.get_state()
    assert result.value == WorkerState.PANICKED
    assert result.error is None


async def test_blueapi_adapter_get_state_returns_error_if_raised():
    blueapi_client = BlueapiRestClient()
    blueapi_client.get_state = MagicMock(side_effect=ServiceUnavailableError)
    blueapi_adapter = BlueapiClientAdapter(client=blueapi_client)
    result = await blueapi_adapter.get_state()
    assert result.value is None
    assert isinstance(result.error, ServiceUnavailableError)


async def test_blueapi_adapter_run_task_returns_blueapi_response_with_task_response():
    blueapi_client = BlueapiRestClient()

    def run_blocking(
        req: TaskRequest,
    ) -> Iterable[DataEvent | WorkerEvent | ProgressEvent]:
        yield from [
            WorkerEvent(
                state=WorkerState.IDLE,
                task_status=TaskStatus(
                    task_id="blueapi_task_id",
                    result=TaskResult(outcome="success", result=None, type="NoneType"),
                    task_complete=True,
                    task_failed=False,
                ),
            )
        ]

    blueapi_client.run_blocking = run_blocking
    blueapi_adapter = BlueapiClientAdapter(client=blueapi_client)

    result = await blueapi_adapter.run_task(
        TaskRequest(name="sleep", params={"time": 10}, instrument_session="abc")
    )
    assert result.value == TaskStatus(
        task_id="blueapi_task_id",
        result=TaskResult(outcome="success", result=None, type="NoneType"),
        task_complete=True,
        task_failed=False,
    )
    assert result.error is None


@pytest.mark.parametrize(
    "error",
    [
        BlueskyRemoteControlError(),
        InvalidParametersError(errors=[]),
        UnknownPlanError(),
        ServiceUnavailableError(),
    ],
)
async def test_blueapi_adapter_run_task_returns_error_if_raised(error: Exception):
    blueapi_client = BlueapiRestClient()

    def error_generator(*_):
        raise error
        yield

    blueapi_client.run_blocking = MagicMock(side_effect=error_generator)
    blueapi_adapter = BlueapiClientAdapter(client=blueapi_client)

    result = await blueapi_adapter.run_task(
        TaskRequest(name="sleep", params={"time": 10}, instrument_session="abc")
    )
    assert result.value is None
    assert isinstance(result.error, type(error))


@pytest.mark.parametrize("value, error", [[None, None], ["some_value", Exception]])
def test_blueapi_result_must_have_exactly_one_of_value_or_error_set(
    value: str | None, error: Exception | None
):
    with pytest.raises(ValueError):
        BlueapiResult(value=value, error=error)


async def test_run_task_adds_new_token_source_with_fedid_to_rest_client():
    blueapi_client = BlueapiRestClient()
    blueapi_client.run_blocking = MagicMock()
    blueapi_adapter = BlueapiClientAdapter(client=blueapi_client)
    assert blueapi_client.session_manager is None
    await blueapi_adapter.run_task(
        TaskRequest(name="sleep", params={"time": 10}, instrument_session="abc"),
        "abc12345",
    )
    assert (
        isinstance(blueapi_client.session_manager, UDCTokenSource)
        and blueapi_client.session_manager._fedid == "abc12345"
    )


async def test_run_task_catches_error_if_run_blocking_ends_without_complete_status():
    blueapi_client = BlueapiRestClient()
    blueapi_client.run_blocking = MagicMock()
    blueapi_adapter = BlueapiClientAdapter(client=blueapi_client)
    result = await blueapi_adapter.run_task(
        TaskRequest(name="sleep", params={"time": 10}, instrument_session="abc"),
        "abc12345",
    )
    assert (
        isinstance(result.error, BlueskyRemoteControlError)
        and str(result.error) == "Connection closed before plan completed."
    )

    assert result.value is None


async def test_run_task_calls_on_event_with_every_event():
    blueapi_client = BlueapiRestClient()

    events = [MagicMock(), MagicMock(), MagicMock()]
    on_event = MagicMock()

    def run_blocking(
        req: TaskRequest,
    ) -> Iterable[DataEvent | WorkerEvent | ProgressEvent]:
        yield from events

    blueapi_client.run_blocking = run_blocking
    blueapi_adapter = BlueapiClientAdapter(client=blueapi_client)
    await blueapi_adapter.run_task(
        TaskRequest(name="sleep", params={"time": 10}, instrument_session="abc"),
        "abc12345",
        on_event,
    )
    assert on_event.call_count == 3
    assert on_event.call_args_list == [call(event) for event in events]
