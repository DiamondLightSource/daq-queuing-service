from datetime import datetime
from functools import cached_property
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from blueapi.config import OIDCConfig
from blueapi.service.model import TaskRequest
from blueapi.worker.event import TaskError, TaskResult
from fastapi import FastAPI
from fastapi.dependencies.models import Dependant

from constants import TEST_CONFIG_WITH_AUTH_PATH
from daq_queuing_service.app.app import create_app
from daq_queuing_service.app.authentication import User
from daq_queuing_service.app.config import (
    AppConfig,
    ImpersonationConfig,
    LoggingHandlerConfig,
    load_config,
)
from daq_queuing_service.broadcaster import Broadcaster
from daq_queuing_service.external_interaction.blueapi.blueapi_call import (
    BlueapiCall,
    BlueapiCallResponse,
)
from daq_queuing_service.external_interaction.runtime_estimator.client import (
    RuntimeEstimatorClient,
)
from daq_queuing_service.external_interaction.tiled.tiled import cache
from daq_queuing_service.log import LOGGER, setup_logger
from daq_queuing_service.plugins.converter import Converter
from daq_queuing_service.task_queue.queue import TaskQueue
from daq_queuing_service.task_queue.task import (
    Container,
    ContainerPosition,
    Experiment,
    ExperimentDefinition,
    Sample,
    Task,
    TaskWithPosition,
)
from daq_queuing_service.worker.worker import LOGGER as WORKER_LOGGER


@pytest.fixture(autouse=True)
def setup_logger_for_tests():
    for logger in LOGGER, WORKER_LOGGER:
        setup_logger(
            logger=logger,
            stream=LoggingHandlerConfig(),
            graylog=None,  # Don't want to send logs to graylog in unit tests
            propagate=True,
            instrument="ixx",
        )


CONTAINER_POSITION = ContainerPosition(position=2)
CONTAINER = Container(id="", positionInParent=CONTAINER_POSITION)


def make_sample(name: str, id: str, composition: str | None = "chemical"):
    data = {"capillary": "fq1.0"}
    if composition:
        data["composition"] = composition
    return Sample(
        name=name,
        id=id,
        data=data,
        positionInContainer=CONTAINER_POSITION,
        container=CONTAINER,
    )


@pytest.fixture
def tasks() -> list[Task]:
    return [
        Task(
            experiment=Experiment(
                name="test_experiment",
                instrument_session="",
                experiment_definition=ExperimentDefinition(
                    name="test", id=str(i), data={}
                ),
                sample=make_sample(f"test_8_{i}", str(i), composition="chemical"),
            ),
            id=str(i),
            user=User(fedid="abc12345"),
        )
        for i in range(5)
    ]


@pytest.fixture
def bluesky_tasks() -> list[Task]:
    return [
        Task(
            experiment=TaskRequest(
                name="sleep",
                instrument_session="cm12345-1",
                params={"time": i},
            ),
            id=str(i),
        )
        for i in range(5)
    ]


@pytest.fixture
def mock_runtime_estimator_client():
    client = MagicMock()

    def estimate_runtime(tasks: list[Experiment | TaskRequest], instrument: str):
        return len(tasks) * 100

    def estimate_runtime_per_task(
        tasks: list[Experiment | TaskRequest], instrument: str
    ):
        return [100 for _ in tasks]

    client.estimate_runtime = MagicMock(wraps=estimate_runtime)
    client.estimate_runtime_per_task = MagicMock(wraps=estimate_runtime_per_task)
    return client


@pytest.fixture
async def task_queue_no_runtime(
    tasks: list[Task],
    converter: Converter,
):
    queue = TaskQueue(
        converter=converter,
        broadcaster=Broadcaster(),
        instrument="ixx",
        impersonation_config=ImpersonationConfig(),
    )
    await queue.add_tasks(tasks)
    await queue.resume_queue()
    return queue


@pytest.fixture
async def task_queue(
    task_queue_no_runtime: TaskQueue,
    mock_runtime_estimator_client: RuntimeEstimatorClient,
):
    task_queue_no_runtime._runtime_client = mock_runtime_estimator_client
    await task_queue_no_runtime.resume_queue()
    return task_queue_no_runtime


@pytest.fixture
async def task_queue_one_to_many(tasks: list[Task]):
    def construct_blueapi_calls(
        queue: list[TaskWithPosition],
        history: list[TaskWithPosition],
        call_history: list[BlueapiCallResponse],
    ) -> list[BlueapiCall]:
        call_list: list[BlueapiCall] = []
        for task in queue:
            for _ in range(2):
                assert isinstance(task.experiment, Experiment)
                call_list.append(
                    BlueapiCall(
                        parent_task_id=task.id,
                        task_request=TaskRequest(
                            name=task.experiment.experiment_definition.name,
                            params=task.experiment.experiment_definition.data,
                            instrument_session=task.experiment.instrument_session,
                        ),
                    )
                )
        return call_list

    converter = Converter()
    converter.construct_blueapi_calls = construct_blueapi_calls

    queue = TaskQueue(
        converter=converter,
        broadcaster=Broadcaster(),
        impersonation_config=ImpersonationConfig(),
    )
    await queue.add_tasks(tasks)
    await queue.resume_queue()
    return queue


@pytest.fixture
async def task_queue_claimed(task_queue: TaskQueue):
    _ = task_queue.get_next_call_once_available()
    return task_queue


@pytest.fixture
async def task_queue_in_progress(task_queue: TaskQueue):
    first_call = await task_queue.get_next_call_once_available()
    first_call.put_in_progress()
    return task_queue


@pytest.fixture
async def task_queue_with_history(task_queue: TaskQueue):
    for i in range(2):
        call = await task_queue.get_next_call_once_available()
        call.put_in_progress()
        if i % 2:
            await task_queue.complete_call(
                call, TaskResult(result=None, type="NoneType")
            )
        else:
            await task_queue.fail_call(
                call, [TaskError(type="ValueError", message="Error during plan")]
            )
            await task_queue.resume_queue()
    # By this point should have 3 tasks in queue and 2 in history
    for i, call in enumerate(task_queue._call_history):
        # Real timestamps will break tests
        call.time_started = datetime.fromisoformat(f"2026-04-17T15:0{i}:00")
        call.time_completed = datetime.fromisoformat(f"2026-04-17T15:0{i}:59")

    call = await task_queue.get_next_call_once_available()
    call.put_in_progress()
    call.time_started = datetime.fromisoformat("2026-04-17T15:02:00")
    return task_queue


@pytest.fixture()
def converter():
    class DNConverter(Converter):
        def _construct_blueapi_task_request(
            self,
            experiment: Experiment | TaskRequest,
        ) -> TaskRequest:
            match experiment:
                case TaskRequest():
                    return experiment
                case Experiment():
                    return TaskRequest(
                        instrument_session=experiment.instrument_session,
                        name=experiment.experiment_definition.name,
                        params=experiment.experiment_definition.data,
                    )

    return DNConverter()


@pytest.fixture
def oidc_config():
    class MockOIDCConfig(OIDCConfig):
        @cached_property
        def _config_from_oidc_url(self) -> dict[str, Any]:
            # This would usually make a real request, we don't want this in tests
            return {}

        @cached_property
        def jwks_uri(self) -> str:
            return "https://"

    config = load_config(Path(TEST_CONFIG_WITH_AUTH_PATH))
    assert config.oidc is not None
    return MockOIDCConfig.model_validate(config.oidc.model_dump())


@pytest.fixture
def config_with_auth(oidc_config: OIDCConfig):

    config = load_config(Path(TEST_CONFIG_WITH_AUTH_PATH))
    config.oidc = oidc_config
    with patch("daq_queuing_service.__main__.load_config", return_value=config):
        yield config


@pytest.fixture
def app_with_auth(config_with_auth: AppConfig) -> FastAPI:
    return create_app(config_with_auth)


@pytest.fixture
def app_with_authz(config_with_auth: AppConfig):
    """Authentication always passes. Only user abc12345 is authorised"""

    def fake_get_current_user():
        return User(fedid="xyz54321")

    with patch(
        "daq_queuing_service.app.app.build_get_current_user",
        MagicMock(return_value=fake_get_current_user),
    ):
        app = create_app(config_with_auth)
        yield app
    return app


def has_dependency_name(dep: Dependant, name: str) -> bool:
    if getattr(dep.call, "__name__", None) == name:
        return True

    return any(has_dependency_name(child, name) for child in dep.dependencies)


@pytest.fixture(autouse=True)
def patch_get_tiled_client():
    with patch(
        "daq_queuing_service.task_queue.queue.get_tiled_client"
    ) as mock_get_metadata_from_tiled:
        yield mock_get_metadata_from_tiled


@pytest.fixture(autouse=True)
def patch_get_metadata_from_tiled():
    with patch(
        "daq_queuing_service.external_interaction.tiled.tiled.get_metadata_from_tiled",
        MagicMock(return_value=[]),
    ) as mock_get_metadata_from_tiled:
        yield mock_get_metadata_from_tiled


@pytest.fixture(autouse=True)
def tiled_client():
    with patch(
        "daq_queuing_service.plugins.i15_1.i15_1_converter.get_tiled_client"
    ) as mock_get_tiled_client:
        yield mock_get_tiled_client.return_value


@pytest.fixture(autouse=True)
def clear_cache():
    yield
    cache.clear()
