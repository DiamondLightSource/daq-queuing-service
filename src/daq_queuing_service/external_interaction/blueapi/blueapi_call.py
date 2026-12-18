from datetime import datetime
from enum import StrEnum

from blueapi.service.model import TaskRequest
from blueapi.worker.event import TaskError, TaskResult
from pydantic import BaseModel, Field, computed_field


class CallStatus(StrEnum):
    WAITING = "Waiting"  # Waiting in the queue
    CLAIMED = "Claimed"  # Claimed by the worker
    IN_PROGRESS = "In progress"  # In progress inside BlueAPI
    SUCCESS = "Success"  # Completed successfully
    ERROR = "Error"  # Error while trying to run
    SKIPPED = "Skipped"  # Skipped due to error in a previous plan within task

    @property
    def allowed_transitions(self):
        allowed_transitions: dict[CallStatus, set[CallStatus]] = {  # from: to
            CallStatus.WAITING: {CallStatus.CLAIMED, CallStatus.SKIPPED},
            CallStatus.CLAIMED: {
                CallStatus.WAITING,
                CallStatus.IN_PROGRESS,
                CallStatus.ERROR,
            },
            CallStatus.IN_PROGRESS: {CallStatus.SUCCESS, CallStatus.ERROR},
            CallStatus.SUCCESS: set(),
            CallStatus.ERROR: set(),
            CallStatus.SKIPPED: set(),
        }
        return allowed_transitions[self]


class BlueapiCall(BaseModel):
    task_request: TaskRequest
    parent_task_id: str
    status: CallStatus = CallStatus.WAITING
    time_started: datetime | None = None
    time_completed: datetime | None = None
    result: TaskResult | None = None
    errors: list[str | TaskError] = Field(default_factory=list[str | TaskError])
    blueapi_id: str | None = None
    tiled_ids: list[str] = Field(default_factory=list)
    scan_ids: list[int] = Field(default_factory=list[int])
    impersonate_as: str | None = None

    def _update_status(self, new_status: CallStatus):
        """Updates the status of the task, checking that the transition is valid

        Args:
            new_status (Status): New status of the task

        Raises:
            ValueError: Raised if the transition from the task's current status to the
            new status is not permitted.
        """
        allowed = self.status.allowed_transitions
        if new_status not in allowed:
            raise ValueError(
                f"Can't go from current state '{self.status}' to '{new_status}'. "
                + f"Allowed transitions from {self.status}: {allowed}."
            )
        self.status = new_status

    def wait(self):
        """Updates the task status to WAITING"""
        self._update_status(CallStatus.WAITING)

    def claim(self):
        """Updates the task status to CLAIMED"""
        self._update_status(CallStatus.CLAIMED)

    def put_in_progress(self):
        """Updates the task status to IN_PROGRESS and sets the time_started field to the
        current time
        """
        self._update_status(CallStatus.IN_PROGRESS)
        self.time_started = datetime.now()

    def succeed(self, result: TaskResult):
        """Updates the task status to SUCCESS, sets the time_completed field to the
        current time, and sets the result field with the result from blueapi

        Args:
            result (TaskResult): The result of the task from blueapi
        """
        self._update_status(CallStatus.SUCCESS)
        self.result = result
        self.time_completed = datetime.now()

    def fail(self, errors: list[str | TaskError] | None = None):
        """Updates the task status to ERROR, sets the time_completed field to the
        current time, and adds any errors to the errors field.

        Args:
            errors (list[str  |  TaskError] | None, optional): List of errors that
            occurred when trying to run the task. Defaults to None.
        """
        self._update_status(CallStatus.ERROR)
        self.time_completed = datetime.now()
        if errors:
            self.errors.extend(errors)

    def skip(self):
        self._update_status(CallStatus.SKIPPED)

    def to_response(self) -> "BlueapiCallResponse":
        return BlueapiCallResponse.from_blueapi_call(self)

    @computed_field
    @property
    def runtime(self) -> float | None:
        if self.time_completed is not None and self.time_started is not None:
            return self.time_completed.timestamp() - self.time_started.timestamp()


class BlueapiCallResponse(BaseModel):
    task_request: TaskRequest
    parent_task_id: str | None
    status: CallStatus
    time_started: datetime | None
    time_completed: datetime | None
    result: TaskResult | None
    errors: list[str | TaskError]
    blueapi_id: str | None
    tiled_ids: list[str]
    scan_ids: list[int]
    runtime: float | None
    impersonate_as: str | None

    @classmethod
    def from_blueapi_call(cls, blueapi_call: BlueapiCall):
        return cls.model_validate({**blueapi_call.model_dump()})
