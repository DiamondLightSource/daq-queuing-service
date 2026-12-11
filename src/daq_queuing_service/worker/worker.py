import asyncio
import logging
from functools import partial

from blueapi.client.event_bus import AnyEvent
from blueapi.client.rest import (
    BlueskyRemoteControlError,
    InvalidParametersError,
    ServiceUnavailableError,
    UnauthorisedAccessError,
    UnknownPlanError,
)
from blueapi.core import DataEvent
from blueapi.worker import ProgressEvent, TaskStatus, WorkerEvent, WorkerState
from blueapi.worker.event import TaskError, TaskResult

from daq_queuing_service.external_interaction.blueapi.blueapi_adapter import (
    BlueapiClientAdapter,
)
from daq_queuing_service.external_interaction.blueapi.blueapi_call import (
    BlueapiCall,
    CallStatus,
)
from daq_queuing_service.log import add_session_to_logger
from daq_queuing_service.task_queue.queue import TaskQueue

LOGGER = logging.getLogger("Queue Worker")


class QueueWorker:
    def __init__(
        self,
        queue: TaskQueue,
        blueapi_client: BlueapiClientAdapter,
        poll_time_s: float = 1.0,
    ):
        self.poll_time_s = poll_time_s
        self._queue = queue
        self._client = blueapi_client

    async def run_loop(self):
        while True:
            next_call = await self._wait_for_next_task()
            with add_session_to_logger(
                next_call.task_request.instrument_session, LOGGER
            ):
                await self._process_call(next_call)
                self._at_loop_end()

    def _at_loop_end(self):
        LOGGER.info("Loop finished")

    async def _wait_for_next_task(self) -> BlueapiCall:
        while True:
            await self._queue.wait_until_call_available()
            result = await self._client.get_state()
            if result.value == WorkerState.IDLE:
                break
            LOGGER.info(
                f"Waiting for BlueAPI worker to be IDLE, currently {result.value}"
            )
            await asyncio.sleep(self.poll_time_s)
        return await self._queue.get_next_call_once_available()

    async def _process_call(self, call: BlueapiCall):
        LOGGER.info(f"Sending call {call} to BlueAPI")

        result = await self._client.run_task(
            call.task_request,
            call.impersonate_as,
            on_event=partial(self._on_blueapi_event, call=call),
        )

        if result.error:
            await self._handle_run_task_error(call, result.error)
            return

        if call.status == CallStatus.CLAIMED:
            LOGGER.warning(
                f"Call ({call}) status was not updated to in progress even"
                + " though the blueapi task is now complete!"
            )
            call.put_in_progress()

        assert result.value
        task_status: TaskStatus = result.value
        assert task_status.result
        match task_status.result:
            case TaskResult():
                LOGGER.info(
                    f"Call {call} completed successfully:  {task_status.result}"
                )
                await self._queue.complete_call(call, task_status.result)
            case TaskError():
                LOGGER.info(f"Call {call} failed: {task_status.result}. Pausing queue")
                await self._queue.fail_call(call, [task_status.result])

    @staticmethod
    def _on_blueapi_event(event: AnyEvent, call: BlueapiCall):
        LOGGER.debug(f"Got blueapi event: {event}")
        match event:
            case WorkerEvent() as worker_event:
                if (
                    worker_event.state == WorkerState.RUNNING
                    and call.status != CallStatus.IN_PROGRESS
                ):
                    assert worker_event.task_status
                    call.blueapi_id = worker_event.task_status.task_id
                    LOGGER.info(
                        f"Putting call in progress, blueapi ID: {call.blueapi_id}. "
                        + f"Call: ({call})"
                    )
                    call.put_in_progress()
            case ProgressEvent():
                pass

            case DataEvent():
                pass

    async def _handle_run_task_error(
        self,
        call: BlueapiCall,
        error: InvalidParametersError
        | UnknownPlanError
        | ServiceUnavailableError
        | BlueskyRemoteControlError
        | ServiceUnavailableError
        | UnauthorisedAccessError,
    ):
        match error:
            case InvalidParametersError():
                await self._queue.fail_call(
                    call, errors=[str(error) for error in error.errors]
                )
            case UnknownPlanError():
                await self._queue.fail_call(
                    call, [f"Plan not recognised by blueapi: {call.task_request.name}"]
                )
            case (
                BlueskyRemoteControlError()
                | ServiceUnavailableError()
                | UnauthorisedAccessError()
            ):
                # We get these error if the blueapi worker is busy or unavailable
                # Or if we are trying to run as an unauthorised user
                await self._queue.return_call_to_queue(call)
