import threading
import time
import uuid
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import httpx2
import pytest
from blueapi.client.rest import (
    BlueapiRestClient,
)
from blueapi.service.model import (
    TaskRequest,
    TaskResponse,
)
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.testclient import TestClient

from constants import TEST_CONFIG_PATH
from daq_queuing_service.api.api import (
    TaskActionRequest,
    get_current_user,
    protected_routes,
    public_routes,
)
from daq_queuing_service.api.errors import register_exception_handlers
from daq_queuing_service.app.authentication import User
from daq_queuing_service.app.config import load_config
from daq_queuing_service.broadcaster import Broadcaster, Event
from daq_queuing_service.external_interaction.blueapi.blueapi_call import (
    BlueapiCallResponse,
    CallStatus,
)
from daq_queuing_service.plugins.base_plugin import QueuePlugin
from daq_queuing_service.task_queue.queue import QUEUE_EVENTS, PauseReason, TaskQueue
from daq_queuing_service.task_queue.queue_utils import QueueError
from daq_queuing_service.task_queue.task import (
    Experiment,
    Status,
    Task,
    TaskKind,
    TaskWithPosition,
)


@pytest.fixture
def blueapi_client() -> BlueapiRestClient:
    blueapi_client = BlueapiRestClient()
    blueapi_client.create_task = MagicMock(
        return_value=TaskResponse(task_id="blueapi_task_id")
    )
    blueapi_client.clear_task = MagicMock(
        return_value=TaskResponse(task_id="blueapi_task_id")
    )
    return blueapi_client


@pytest.fixture
def broadcaster() -> Broadcaster[QUEUE_EVENTS]:
    return Broadcaster()


@pytest.fixture
def app(
    task_queue_with_history: TaskQueue,
    broadcaster: Broadcaster[QUEUE_EVENTS],
    queue_plugin: QueuePlugin,
) -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(public_routes(task_queue_with_history))
    app.include_router(
        protected_routes(
            task_queue_with_history,
            broadcaster,
            load_config(Path(TEST_CONFIG_PATH)),
            queue_plugin,
        )
    )
    return app


@pytest.fixture
def test_client(app: FastAPI) -> TestClient:
    return TestClient(app)


@pytest.fixture
def test_client_with_auth(app_with_auth: FastAPI) -> TestClient:
    return TestClient(app_with_auth)


@pytest.fixture
def test_client_with_authz(app_with_authz: FastAPI) -> TestClient:
    """Authentication always passes. Only user abc12345 is authorised"""
    return TestClient(app_with_authz)


def test_read_root_returns_expected_string(test_client: TestClient):
    response = test_client.get("/")
    assert response.status_code == 200
    assert (
        response.json()
        == "Welcome to the daq queuing service. "
        + "Visit http://testserver/docs for Uvicorn API."
    )


def test_healthz_returns_healthy(test_client: TestClient):
    response = test_client.get("/healthz")
    assert response.status_code == 200


def test_get_queue_state_returns_queue_state(test_client: TestClient):
    response = test_client.get("/queue/state")
    assert response.status_code == 200
    assert response.json() == {
        "paused": False,
        "last_pause_reason": "Paused as last task errored",
        "estimated_runtime": 300,
    }


def test_resume_changes_queue_state_and_returns_new_state(
    test_client: TestClient,
):
    response = test_client.patch("/queue/state", json={"paused": False})
    assert response.status_code == 200
    assert response.json() == {
        "paused": False,
        "last_pause_reason": PauseReason.ERROR,
        "estimated_runtime": 300,
    }


def test_pause_changes_queue_state_and_returns_new_state(
    test_client: TestClient,
):
    response = test_client.patch("/queue/state", json={"paused": True})
    assert response.status_code == 200
    assert response.json() == {
        "paused": True,
        "last_pause_reason": PauseReason.USER_REQUESTED,
        "estimated_runtime": 300,
    }


def test_get_queued_tasks_returns_queued_task(test_client: TestClient):
    response = test_client.get("/queue")
    assert response.status_code == 200
    assert response.json() == [
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_2",
                    "id": "2",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {"id": "", "positionInParent": {"position": 2}},
                    "positionInContainer": {"position": 2},
                },
                "experiment_definition": {"name": "test", "id": "2", "data": {}},
            },
            "id": "2",
            "status": "In progress",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "2",
                    "status": "In progress",
                    "time_started": "2026-04-17T15:02:00",
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": 0,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        },
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_3",
                    "id": "3",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {"id": "", "positionInParent": {"position": 2}},
                    "positionInContainer": {"position": 2},
                },
                "experiment_definition": {"name": "test", "id": "3", "data": {}},
            },
            "id": "3",
            "status": "Queued",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "3",
                    "status": "Waiting",
                    "time_started": None,
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": 1,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        },
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_4",
                    "id": "4",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {"id": "", "positionInParent": {"position": 2}},
                    "positionInContainer": {"position": 2},
                },
                "experiment_definition": {"name": "test", "id": "4", "data": {}},
            },
            "id": "4",
            "status": "Queued",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "4",
                    "status": "Waiting",
                    "time_started": None,
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": 2,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        },
    ]


def test_get_queued_tasks_can_filter_by_task_status(test_client: TestClient):
    response = test_client.get("/queue", params={"status": Status.IN_PROGRESS})
    assert response.status_code == 200
    assert response.json() == [
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_2",
                    "id": "2",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {"id": "", "positionInParent": {"position": 2}},
                    "positionInContainer": {"position": 2},
                },
                "experiment_definition": {"name": "test", "id": "2", "data": {}},
            },
            "id": "2",
            "status": "In progress",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "2",
                    "status": "In progress",
                    "time_started": "2026-04-17T15:02:00",
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": 0,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        }
    ]


def test_export_experiments_returns_all_queued_experiments(test_client: TestClient):
    response = test_client.get("/experiments")
    assert response.status_code == 200
    assert response.json() == [
        {
            "name": "test_experiment",
            "instrument_session": "",
            "sample": {
                "name": "test_8_2",
                "id": "2",
                "data": {"capillary": "fq1.0", "composition": "chemical"},
                "container": {"id": "", "positionInParent": {"position": 2}},
                "positionInContainer": {"position": 2},
            },
            "experiment_definition": {"name": "test", "id": "2", "data": {}},
        },
        {
            "name": "test_experiment",
            "instrument_session": "",
            "sample": {
                "name": "test_8_3",
                "id": "3",
                "data": {"capillary": "fq1.0", "composition": "chemical"},
                "container": {"id": "", "positionInParent": {"position": 2}},
                "positionInContainer": {"position": 2},
            },
            "experiment_definition": {"name": "test", "id": "3", "data": {}},
        },
        {
            "name": "test_experiment",
            "instrument_session": "",
            "sample": {
                "name": "test_8_4",
                "id": "4",
                "data": {"capillary": "fq1.0", "composition": "chemical"},
                "container": {"id": "", "positionInParent": {"position": 2}},
                "positionInContainer": {"position": 2},
            },
            "experiment_definition": {"name": "test", "id": "4", "data": {}},
        },
    ]


def test_result_of_export_experiments_can_be_added_to_queue(test_client: TestClient):
    export_response = test_client.get("/experiments")
    add_tasks_response = test_client.post("/queue", json=export_response.json())
    assert add_tasks_response.status_code == 200
    assert len(test_client.get("/experiments").json()) == 6


async def test_get_all_tasks_returns_all_tasks(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    response = test_client.get("/tasks")
    assert response.status_code == 200
    assert response.json() == jsonable_encoder(
        await task_queue_with_history.get_tasks()
    )


async def test_get_all_tasks_can_filter_by_task_status(test_client: TestClient):
    response = test_client.get("/tasks", params={"status": Status.COMPLETE})
    assert response.status_code == 200
    assert response.json() == [
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_1",
                    "id": "1",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {"id": "", "positionInParent": {"position": 2}},
                    "positionInContainer": {"position": 2},
                },
                "experiment_definition": {"name": "test", "id": "1", "data": {}},
            },
            "id": "1",
            "status": "Complete",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "1",
                    "status": "Success",
                    "time_started": "2026-04-17T15:01:00",
                    "time_completed": "2026-04-17T15:01:59",
                    "result": {
                        "outcome": "success",
                        "result": None,
                        "type": "NoneType",
                    },
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": 59.0,
                }
            ],
            "position": None,
            "kind": "Experiment",
            "user": None,
            "runtime": 59.0,
            "estimated_runtime": 100,
            "hold_reason": None,
        }
    ]


async def test_get_completed_tasks_returns_completed_tasks(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    response = test_client.get("/history")
    assert response.status_code == 200
    assert response.json() == jsonable_encoder(
        await task_queue_with_history.get_history()
    )


async def test_add_tasks_to_queue_adds_to_queue_and_and_returns_task_ids(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    response = test_client.post(
        "/queue",
        json=[
            {
                "name": "add_tasks",
                "params": {"time": 10},
                "instrument_session": "abc",
            }
        ],
    )

    assert response.status_code == 200
    task_ids: list[str] = response.json()
    [uuid.UUID(task_id) for task_id in task_ids]

    assert await task_queue_with_history.get_task_by_position(-1) == TaskWithPosition(
        experiment=TaskRequest(
            name="add_tasks",
            params={"time": 10},
            instrument_session="abc",
        ),
        id=task_ids[-1],
        blueapi_calls=[
            BlueapiCallResponse(
                task_request=TaskRequest(
                    name="add_tasks", params={"time": 10}, instrument_session="abc"
                ),
                parent_task_id=task_ids[-1],
                status=CallStatus.WAITING,
                time_started=None,
                time_completed=None,
                result=None,
                errors=[],
                blueapi_id=None,
                tiled_ids=[],
                scan_ids=[],
                runtime=None,
            )
        ],
        position=3,
        status=Status.QUEUED,
        kind=TaskKind.PLAN,
        user=None,
        runtime=None,
        estimated_runtime=100,
        hold_reason=None,
    )


async def test_add_tasks_to_queue_adds_user_to_task_object(
    app: FastAPI, task_queue_with_history: TaskQueue
):
    user = User(fedid="abc12345", email="joe.blogs@diamond.ac.uk", name="Joe Blogs")
    app.dependency_overrides[get_current_user] = lambda: user
    test_client = TestClient(app)

    task_id = test_client.post(
        "/queue",
        json=[
            {
                "name": "add_tasks",
                "params": {"time": 10},
                "instrument_session": "abc",
            }
        ],
    ).json()[0]
    task = await task_queue_with_history.get_task_by_id(task_id)
    assert task
    assert task.user == user


async def test_add_tasks_to_queue_validates_new_tasks_and_gives_expected_error_if_fails(
    test_client: TestClient,
    task_queue_with_history: TaskQueue,
    queue_plugin: QueuePlugin,
):
    class SomeError(Exception): ...

    def fail_validation(experiments: list[TaskRequest | Experiment]):
        raise SomeError("Validation failed because xyz")

    queue_plugin.validate = fail_validation

    response = test_client.post(
        "/queue",
        json=[{"name": "", "params": {}, "instrument_session": ""}],
    )

    assert response.status_code == 422
    assert response.json() == {
        "error": "validation_error",
        "message": "Validation failed because xyz",
    }


async def test_if_sync_fails_after_tasks_added_then_contents_restored_and_error(
    test_client: TestClient,
    task_queue_with_history: TaskQueue,
    queue_plugin: QueuePlugin,
):
    assert task_queue_with_history._queue == ["2", "3", "4"]

    class SomeError(Exception): ...

    def fail_conversion(
        current_task: TaskWithPosition | None,
        queue: list[Task],
        history: list[TaskWithPosition],
        call_history: list[BlueapiCallResponse],
    ):
        raise SomeError("Conversion failed because xyz")

    queue_plugin.pre_process = fail_conversion

    response = test_client.post(
        "/queue",
        json=[{"name": "", "params": {}, "instrument_session": ""}],
    )

    assert response.status_code == 422
    assert response.json() == {
        "error": "plugin_error",
        "message": "SomeError: Conversion failed because xyz",
    }
    assert task_queue_with_history._queue == ["2", "3", "4"]


@pytest.mark.parametrize(
    "payload, position, expected_status_code, expected_response_json",
    [
        [
            [
                {
                    "name": "test",
                    "params": {"time": 10},
                    "instrument_session": "abc",
                }
            ],
            -1,
            400,
            {"error": "negative_position", "message": "Position must be >= 0, got -1"},
        ],
        [
            [
                {
                    "name": "test",
                    "params": {"time": 10},
                }
            ],
            0,
            422,
            {
                "detail": [
                    {
                        "type": "missing",
                        "loc": ["body", 0, "TaskRequest", "instrument_session"],
                        "msg": "Field required",
                        "input": {"name": "test", "params": {"time": 10}},
                    },
                    {
                        "type": "missing",
                        "loc": ["body", 0, "Experiment", "instrument_session"],
                        "msg": "Field required",
                        "input": {"name": "test", "params": {"time": 10}},
                    },
                    {
                        "type": "missing",
                        "loc": ["body", 0, "Experiment", "sample"],
                        "msg": "Field required",
                        "input": {"name": "test", "params": {"time": 10}},
                    },
                    {
                        "type": "missing",
                        "loc": ["body", 0, "Experiment", "experiment_definition"],
                        "msg": "Field required",
                        "input": {"name": "test", "params": {"time": 10}},
                    },
                ]
            },
        ],
    ],
)
def test_add_tasks_to_queue_with_bad_payload_gives_expected_error_responses(
    test_client: TestClient,
    payload: dict[str, Any],
    position: int,
    expected_status_code: int,
    expected_response_json: dict[str, Any],
):

    response = test_client.post("/queue", json=payload, params={"position": position})

    assert response.status_code == expected_status_code
    assert response.json() == expected_response_json


async def test_move_task_moves_task_and_returns_position(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    last_task_before = await task_queue_with_history.get_task_by_position(-1)
    second_last_task_before = await task_queue_with_history.get_task_by_position(-2)
    assert last_task_before
    assert second_last_task_before

    response = test_client.post(
        "/queue/move",
        params={
            "task_id": second_last_task_before.id,
            "new_position": last_task_before.position,
        },
    )

    assert response.json() == last_task_before.position

    last_task_after = await task_queue_with_history.get_task_by_position(-1)
    second_last_task_after = await task_queue_with_history.get_task_by_position(-2)
    assert last_task_after
    assert second_last_task_after

    assert response.status_code == 200
    assert last_task_after.id == second_last_task_before.id
    assert second_last_task_after.id == last_task_before.id


@pytest.mark.parametrize(
    "task_id, new_position, expected_status_code, expected_response_json",
    [
        [
            "bad_task_id",
            5,
            404,
            {
                "error": "task_not_found",
                "message": "'No task found matching id: bad_task_id'",
            },
        ],
        [
            "0",
            5,
            409,
            {"error": "task_not_in_queue", "message": "Task 0 isn't present in queue"},
        ],
        [
            "2",
            5,
            409,
            {
                "error": "task_in_progress",
                "message": "Cannot move task '2', it is currently in progress!",
            },
        ],
        [
            "3",
            -1,
            400,
            {"error": "negative_position", "message": "Position must be >= 0, got -1"},
        ],
    ],
)
def test_move_task_with_bad_params_gives_expected_error_responses(
    test_client: TestClient,
    task_id: str,
    new_position: int,
    expected_status_code: int,
    expected_response_json: dict[str, Any],
):

    response = test_client.post(
        "/queue/move",
        params={
            "task_id": task_id,
            "new_position": new_position,
        },
    )

    assert response.status_code == expected_status_code
    assert response.json() == expected_response_json


async def test_put_tasks_on_hold_updates_task_status(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    payload = TaskActionRequest(
        task_ids=task_queue_with_history._queue[1:]
    ).model_dump()

    response = test_client.post("/queue/tasks/put_on_hold", json=payload)

    assert response.status_code == 200

    queue = await task_queue_with_history.get_queue()
    assert len(queue) == 3
    for task in queue[1:]:
        assert task.status == Status.ON_HOLD


async def test_put_on_hold_task_on_hold_returns_expected_response(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    payload = TaskActionRequest(task_ids=task_queue_with_history._queue).model_dump()

    response = test_client.post("/queue/tasks/put_on_hold", json=payload)

    assert response.status_code == 409
    assert response.json() == {
        "error": "task_in_progress",
        "message": "Cannot move task '2', it is currently in progress!",
    }

    queue = await task_queue_with_history.get_queue()
    assert len(queue) == 3
    for task in queue:
        if task.position == 0:
            assert task.status == Status.IN_PROGRESS
        else:
            assert task.status == Status.QUEUED


async def test_take_tasks_off_hold_updates_task_status(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    payload = TaskActionRequest(
        task_ids=task_queue_with_history._queue[1:]
    ).model_dump()

    test_client.post("/queue/tasks/put_on_hold", json=payload)
    response = test_client.post("/queue/tasks/take_off_hold", json=payload)

    assert response.status_code == 200

    queue = await task_queue_with_history.get_queue()
    assert len(queue) == 3
    for task in queue[1:]:
        assert task.status == Status.QUEUED


async def test_cancel_tasks_removes_task_from_queue_and_returns_tasks(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    queue = await task_queue_with_history.get_queue()
    last_two_task_ids = [task.id for task in queue[-2:]]

    response = test_client.request(
        "DELETE",
        "/queue/tasks",
        json=TaskActionRequest(task_ids=last_two_task_ids).model_dump(),
    )

    queue_after = await task_queue_with_history.get_queue()
    task_ids_after = [task.id for task in queue_after]
    assert response.status_code == 200
    assert not any(task_id in task_ids_after for task_id in last_two_task_ids)
    assert response.json() == [
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_3",
                    "id": "3",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {"id": "", "positionInParent": {"position": 2}},
                    "positionInContainer": {"position": 2},
                },
                "experiment_definition": {"name": "test", "id": "3", "data": {}},
            },
            "id": "3",
            "status": "Cancelled",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "3",
                    "status": "Waiting",
                    "time_started": None,
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": None,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        },
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_4",
                    "id": "4",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {"id": "", "positionInParent": {"position": 2}},
                    "positionInContainer": {"position": 2},
                },
                "experiment_definition": {"name": "test", "id": "4", "data": {}},
            },
            "id": "4",
            "status": "Cancelled",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "4",
                    "status": "Waiting",
                    "time_started": None,
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": None,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        },
    ]


@pytest.mark.parametrize(
    "payload, expected_status_code, expected_response_json",
    [
        [
            {"wrong": "field"},
            422,
            {
                "detail": [
                    {
                        "type": "missing",
                        "loc": ["body", "task_ids"],
                        "msg": "Field required",
                        "input": {"wrong": "field"},
                    }
                ]
            },
        ],
        [
            TaskActionRequest(task_ids=["doesn't exist"]).model_dump(),
            404,
            {
                "error": "task_not_found",
                "message": '"No task found matching id: doesn\'t exist"',
            },
        ],
        [
            TaskActionRequest(task_ids=["2", "3", "4"]).model_dump(),
            409,
            {
                "error": "task_in_progress",
                "message": "Cannot move task '2', it is currently in progress!",
            },
        ],
        [
            TaskActionRequest(task_ids=["1", "2", "3", "4"]).model_dump(),
            409,
            {"error": "task_not_in_queue", "message": "Task 1 isn't present in queue"},
        ],
    ],
)
def test_cancel_tasks_with_bad_payloads_gives_expected_error_responses(
    test_client: TestClient,
    payload: str | dict[str, Any],
    expected_status_code: int,
    expected_response_json: dict[str, Any],
):

    response = test_client.request(
        "DELETE",
        "/queue/tasks",
        json=payload,
    )

    assert response.status_code == expected_status_code
    assert response.json() == expected_response_json


async def test_cancel_all_tasks_removes_all_queued_tasks_from_queue_and_returns_them(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    queue = await task_queue_with_history.get_queue()
    should_be_cancelled = [task for task in queue if task.status == Status.QUEUED]
    response = test_client.request("DELETE", "/queue")

    queue_after = await task_queue_with_history.get_queue()
    task_ids_after = [task.id for task in queue_after]
    assert response.status_code == 200
    assert not any(task_id in task_ids_after for task_id in should_be_cancelled)
    assert response.json() == [
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_3",
                    "id": "3",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {
                        "id": "",
                        "positionInParent": {
                            "position": 2,
                        },
                    },
                    "positionInContainer": {
                        "position": 2,
                    },
                },
                "experiment_definition": {"name": "test", "id": "3", "data": {}},
            },
            "id": "3",
            "status": "Cancelled",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "3",
                    "status": "Waiting",
                    "time_started": None,
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": None,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        },
        {
            "experiment": {
                "name": "test_experiment",
                "instrument_session": "",
                "sample": {
                    "name": "test_8_4",
                    "id": "4",
                    "data": {"capillary": "fq1.0", "composition": "chemical"},
                    "container": {
                        "id": "",
                        "positionInParent": {
                            "position": 2,
                        },
                    },
                    "positionInContainer": {
                        "position": 2,
                    },
                },
                "experiment_definition": {"name": "test", "id": "4", "data": {}},
            },
            "id": "4",
            "status": "Cancelled",
            "blueapi_calls": [
                {
                    "task_request": {
                        "name": "test",
                        "params": {},
                        "instrument_session": "",
                    },
                    "parent_task_id": "4",
                    "status": "Waiting",
                    "time_started": None,
                    "time_completed": None,
                    "result": None,
                    "errors": [],
                    "blueapi_id": None,
                    "tiled_ids": [],
                    "scan_ids": [],
                    "runtime": None,
                }
            ],
            "position": None,
            "kind": "Experiment",
            "user": None,
            "runtime": None,
            "estimated_runtime": 100,
            "hold_reason": None,
        },
    ]


def test_get_task_by_position_returns_expected_task(test_client: TestClient):
    response = test_client.get("/queue/1")
    assert response.status_code == 200
    assert response.json() == {
        "experiment": {
            "name": "test_experiment",
            "instrument_session": "",
            "sample": {
                "name": "test_8_3",
                "id": "3",
                "data": {"capillary": "fq1.0", "composition": "chemical"},
                "container": {
                    "id": "",
                    "positionInParent": {
                        "position": 2,
                    },
                },
                "positionInContainer": {
                    "position": 2,
                },
            },
            "experiment_definition": {"name": "test", "id": "3", "data": {}},
        },
        "id": "3",
        "status": "Queued",
        "blueapi_calls": [
            {
                "task_request": {
                    "name": "test",
                    "params": {},
                    "instrument_session": "",
                },
                "parent_task_id": "3",
                "status": "Waiting",
                "time_started": None,
                "time_completed": None,
                "result": None,
                "errors": [],
                "blueapi_id": None,
                "tiled_ids": [],
                "scan_ids": [],
                "runtime": None,
            }
        ],
        "position": 1,
        "kind": "Experiment",
        "user": None,
        "runtime": None,
        "estimated_runtime": 100,
        "hold_reason": None,
    }


def test_get_task_by_id_returns_expected_task(test_client: TestClient):
    response = test_client.get("/tasks/3")
    assert response.status_code == 200
    assert response.json() == {
        "experiment": {
            "name": "test_experiment",
            "instrument_session": "",
            "sample": {
                "name": "test_8_3",
                "id": "3",
                "data": {"capillary": "fq1.0", "composition": "chemical"},
                "container": {
                    "id": "",
                    "positionInParent": {
                        "position": 2,
                    },
                },
                "positionInContainer": {
                    "position": 2,
                },
            },
            "experiment_definition": {"name": "test", "id": "3", "data": {}},
        },
        "id": "3",
        "status": "Queued",
        "blueapi_calls": [
            {
                "task_request": {
                    "name": "test",
                    "params": {},
                    "instrument_session": "",
                },
                "parent_task_id": "3",
                "status": "Waiting",
                "time_started": None,
                "time_completed": None,
                "result": None,
                "errors": [],
                "blueapi_id": None,
                "tiled_ids": [],
                "scan_ids": [],
                "runtime": None,
            }
        ],
        "position": 1,
        "kind": "Experiment",
        "user": None,
        "runtime": None,
        "estimated_runtime": 100,
        "hold_reason": None,
    }


def test_get_task_by_id_gives_error_if_task_id_does_not_exist(test_client: TestClient):
    response = test_client.get("/tasks/fake_id")
    assert response.status_code == 404
    assert response.json() == {
        "error": "task_not_found",
        "message": "'No task found matching id: fake_id'",
    }


def test_get_call_queue_returns_calls_in_call_queue(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    response = test_client.get("/call_queue")
    assert response.status_code == 200
    assert response.json() == jsonable_encoder(task_queue_with_history._call_queue)


def test_get_call_history_returns_calls_in_call_queue(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    response = test_client.get("/call_history")
    assert response.status_code == 200
    assert response.json() == jsonable_encoder(task_queue_with_history._call_history)


async def test_clear_history_deletes_history(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    assert await task_queue_with_history.get_history()
    response = test_client.delete("/history")
    assert response.status_code == 200
    assert not await task_queue_with_history.get_history()


def test_any_queue_error_caught_by_error_handler(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    class SomeError(QueueError): ...

    with patch.object(
        task_queue_with_history, "add_tasks", side_effect=SomeError("Error in queue")
    ):
        response = test_client.post(
            "/queue",
            json=[
                {
                    "name": "add_tasks",
                    "params": {"time": 10},
                    "instrument_session": "abc",
                }
            ],
        )

    assert response.status_code == 409


def test_get_config_returns_config(test_client: TestClient):
    response = test_client.get("/config")
    assert response.status_code == 200
    assert response.json()["plugin"] == {
        "path": "daq_queuing_service.plugins",
        "name": "QueuePlugin",
    }


@pytest.mark.skip("Can't get TestClient to play nicely with SSE")
async def test_stream_events_streams_all_events_from_broadcaster(
    test_client: TestClient, broadcaster: Broadcaster[QUEUE_EVENTS]
):
    events_to_send: list[Event[QUEUE_EVENTS]] = [
        Event(type="queue_update", data=i) for i in range(5)
    ]
    received: list[str] = []

    def read_stream():
        with test_client.stream("GET", "/events") as response:
            for line in response.iter_raw():
                # Never getting response
                if not line:
                    continue

                received.append(line.decode())
                if len(received) == 5:
                    break

    thread = threading.Thread(target=read_stream)
    thread.start()
    time.sleep(0.1)
    for event in events_to_send:
        broadcaster.broadcast(event)

    time.sleep(0.2)
    assert len(received) == 5
    assert received != []


@pytest.mark.parametrize(
    "endpoint, method",
    [
        ("/config", "get"),
        ("/queue/state", "patch"),
        ("/queue", "get"),
        ("/queue", "post"),
        ("/queue", "delete"),
        ("/queue/move", "post"),
        ("/queue/tasks", "delete"),
        ("/queue/5", "get"),
        ("/tasks", "get"),
        ("/tasks/task_id", "get"),
        ("/history", "get"),
        ("/history", "delete"),
        ("/call_queue", "get"),
        ("/call_history", "get"),
        ("/events", "get"),
    ],
)
def test_endpoints_blocked_by_authentication_check_if_no_token_provided(
    endpoint: str, method: str, test_client_with_auth: TestClient
):
    response: httpx2.Response = getattr(test_client_with_auth, method)(endpoint)
    assert response.status_code == 401
    assert response.json() == {"detail": "Not authenticated"}


@pytest.mark.parametrize(
    "endpoint, method",
    [("/", "get"), ("/healthz", "get"), ("/queue/state", "get")],
)
def test_public_endpoints_not_blocked_by_auth(
    endpoint: str, method: str, test_client_with_auth: TestClient
):
    response: httpx2.Response = getattr(test_client_with_auth, method)(endpoint)
    assert response.status_code == 200


@pytest.mark.parametrize(
    "endpoint, method",
    [
        ("/config", "get"),
        ("/queue/state", "patch"),
        ("/queue", "get"),
        ("/queue", "post"),
        ("/queue", "delete"),
        ("/queue/move", "post"),
        ("/queue/tasks", "delete"),
        ("/queue/5", "get"),
        ("/tasks", "get"),
        ("/tasks/task_id", "get"),
        ("/history", "get"),
        ("/history", "delete"),
        ("/call_queue", "get"),
        ("/call_history", "get"),
        ("/events", "get"),
    ],
)
def test_endpoints_blocked_by_authorisation_check_if_user_not_in_whitelist(
    endpoint: str, method: str, test_client_with_authz: TestClient
):
    response: httpx2.Response = getattr(test_client_with_authz, method)(endpoint)
    assert response.status_code == 403
    assert response.json() == {
        "detail": "Not authorised. You are not in the whitelist of authorised FedIDs"
    }


def test_get_current_user_returns_user_from_request_state():
    request = MagicMock()
    user = User(fedid="abc12345")
    request.state.user = user
    assert get_current_user(request) == user


def test_sync_syncs_queue_and_returns_200(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    task_queue_with_history.sync = MagicMock(wraps=task_queue_with_history.sync)
    response = test_client.post("/sync")
    assert response.status_code == 200
    task_queue_with_history.sync.assert_called_once()


def test_if_sync_fails_then_error_returned(
    test_client: TestClient, task_queue_with_history: TaskQueue
):
    task_queue_with_history.sync = MagicMock(wraps=task_queue_with_history.sync)
    task_queue_with_history._plugin.pre_process = MagicMock(
        side_effect=ValueError("Plugin pre process failed")
    )
    response = test_client.post("/sync")
    assert response.status_code == 422
    assert response.json() == {
        "error": "plugin_error",
        "message": "ValueError: Plugin pre process failed",
    }
