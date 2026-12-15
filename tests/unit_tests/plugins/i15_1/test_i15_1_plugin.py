import json
from copy import deepcopy
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from blueapi.service.model import TaskRequest
from blueapi.worker.event import TaskError, TaskResult
from daq_config_server.models.i15_1.queue_parameters import QueueParameters
from daq_config_server.models.i15_1.standards_puck import (
    STANDARD_CAPILLARY,
    STANDARD_SAMPLE,
    StandardsPin,
    StandardsPuck,
)

from daq_queuing_service.broadcaster import Broadcaster, serialise
from daq_queuing_service.plugins.i15_1.auxiliary import (
    Q_MAX_OPTIONS,
    AuxiliaryScan,
    AuxiliaryScanType,
    TiledAuxiliary,
    get_efficient_temperatures,
)
from daq_queuing_service.plugins.i15_1.i15_1_plugin import I151Plugin, QueuedAuxiliary
from daq_queuing_service.plugins.i15_1.plans import ScanType
from daq_queuing_service.task_queue.queue import TaskQueue
from daq_queuing_service.task_queue.task import (
    Container,
    ContainerPosition,
    Experiment,
    ExperimentDefinition,
    Sample,
    Status,
    Task,
    TaskKind,
    TaskWithPosition,
)

from ...conftest import make_sample


@pytest.fixture
def i15_1_tasks():
    tasks = [
        Task(
            experiment=Experiment(
                name="task_0",
                instrument_session="cm12345-1",
                sample=Sample(
                    name="sample_0_2",
                    id="0",
                    data={"capillary": "fq1.0", "composition": "chemical"},
                    container=Container(
                        id="", positionInParent=ContainerPosition(position=2)
                    ),
                    positionInContainer=ContainerPosition(position=2),
                ),
                experiment_definition=ExperimentDefinition(
                    name="experiment_1",
                    id="",
                    data={
                        "time_per_pdf": 5,
                        "list_of_temperatures": [0, 20],
                        "settle_time": 5,
                        "ramp_rate": 10,
                        "q_max": 30,
                    },
                ),
            ),
            id="0",
            blueapi_calls=[],
            user=None,
        ),
        Task(
            experiment=Experiment(
                name="task_1",
                instrument_session="cm12345-1",
                sample=Sample(
                    name="sample_1_2",
                    id="1",
                    data={"capillary": "fq1.0", "composition": "chemical"},
                    container=Container(
                        id="", positionInParent=ContainerPosition(position=2)
                    ),
                    positionInContainer=ContainerPosition(position=2),
                ),
                experiment_definition=ExperimentDefinition(
                    name="experiment_2",
                    id="",
                    data={
                        "time_per_pdf": 10,
                        "list_of_temperatures": [100, 120],
                        "settle_time": 5,
                        "ramp_rate": 10,
                        "q_max": 25,
                    },
                ),
            ),
            id="1",
            blueapi_calls=[],
            user=None,
        ),
        Task(
            experiment=Experiment(
                name="task_2",
                instrument_session="cm12345-1",
                sample=Sample(
                    name="sample_2_2",
                    id="2",
                    data={"capillary": "fq1.0", "composition": "chemical"},
                    container=Container(
                        id="", positionInParent=ContainerPosition(position=2)
                    ),
                    positionInContainer=ContainerPosition(position=2),
                ),
                experiment_definition=ExperimentDefinition(
                    name="experiment_3",
                    id="",
                    data={
                        "time_per_pdf": 10,
                        "list_of_temperatures": [200, 220],
                        "settle_time": 5,
                        "ramp_rate": 10,
                        "q_max": 35,
                    },
                ),
            ),
            id="2",
            blueapi_calls=[],
            user=None,
        ),
        Task(
            experiment=Experiment(
                name="task_3",
                instrument_session="cm12345-1",
                sample=Sample(
                    name="sample_3_2",
                    id="3",
                    data={"capillary": "fq1.0", "composition": "chemical"},
                    container=Container(
                        id="", positionInParent=ContainerPosition(position=2)
                    ),
                    positionInContainer=ContainerPosition(position=2),
                ),
                experiment_definition=ExperimentDefinition(
                    name="experiment_4",
                    id="",
                    data={
                        "time_per_pdf": 20,
                        "q_max": 40,
                    },
                ),
            ),
            id="3",
            blueapi_calls=[],
            user=None,
        ),
        Task(
            experiment=Experiment(
                name="task_4",
                instrument_session="cm12345-1",
                sample=Sample(
                    name="sample_4_2",
                    id="4",
                    data={"capillary": "fq1.0", "composition": "chemical"},
                    container=Container(
                        id="", positionInParent=ContainerPosition(position=2)
                    ),
                    positionInContainer=ContainerPosition(position=2),
                ),
                experiment_definition=ExperimentDefinition(
                    name="experiment_5",
                    id="",
                    data={
                        "time_per_pdf": 25,
                        "list_of_temperatures": [400, 420],
                        "settle_time": 5,
                        "ramp_rate": 10,
                        "q_max": 25,
                    },
                ),
            ),
            id="4",
            blueapi_calls=[],
            user=None,
        ),
    ]

    return tasks


def make_background_task(
    capillary: STANDARD_CAPILLARY, time_per_pdf: int, q_max: Q_MAX_OPTIONS
) -> tuple[Task, AuxiliaryScan]:
    background = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary=capillary, contents=None),
        time_per_pdf=time_per_pdf,
        q_max=q_max,
    )
    return Task(
        experiment=I151Plugin()._construct_auxiliary_experiment(background, "cm12345-1")
    ), background


def assert_tasks_equal(task1: Task | TaskWithPosition, task2: Task | TaskWithPosition):
    # Check two tasks are equal other than the generated UUID
    copy1 = type(task1).model_validate(task1)
    copy2 = type(task2).model_validate(task2)
    copy1.id = copy2.id = ""
    assert task1 == task2


def create_task_dict(task_id: str, experiment: dict[str, Any]) -> dict[str, Any]:
    return {
        "experiment": experiment,
        "id": task_id,
        "blueapi_calls": [],
        "status": Status.QUEUED,
        "kind": TaskKind.EXPERIMENT,
        "user": None,
        "runtime": None,
        "estimated_runtime": None,
    }


def air_task(
    task_id: str,
    instrument_session: str,
    time_per_pdf: float,
    q_max: Q_MAX_OPTIONS,
) -> dict[str, Any]:
    return create_task_dict(
        task_id,
        {
            "name": "Air",
            "instrument_session": instrument_session,
            "sample": None,
            "experiment_definition": {
                "name": "Air",
                "id": "",
                "data": {
                    "time_per_pdf": time_per_pdf,
                    "q_max": q_max,
                    "required_auxiliary_scans": [],
                },
            },
        },
    )


def empty_capillary_task(
    task_id: str,
    instrument_session: str,
    time_per_pdf: float,
    q_max: Q_MAX_OPTIONS,
    list_of_temperatures: list[int] | None,
    capillary: STANDARD_CAPILLARY,
    standards_puck: StandardsPuck,
) -> dict[str, Any]:
    data: dict[str, Any] = {
        "time_per_pdf": time_per_pdf,
        "q_max": q_max,
        "required_auxiliary_scans": [
            {
                "instrument_session": instrument_session,
                "pin": None,
                "time_per_pdf": time_per_pdf,
                "q_max": q_max,
                "required_temperatures": None,
                "temperatures_to_run": None,
                "kind": AuxiliaryScanType.AIR,
            },
        ],
    }
    if list_of_temperatures is not None:
        data.update(
            {
                "list_of_temperatures": get_efficient_temperatures(list_of_temperatures)
                if list_of_temperatures
                else None,
                "ramp_rate": 0,
                "settle_time": 10,
            }
        )
    return create_task_dict(
        task_id,
        {
            "name": f"Empty {capillary} - Empty Capillary",
            "instrument_session": instrument_session,
            "sample": {
                "name": f"Empty {capillary}",
                "id": "",
                "data": {"capillary": capillary, "composition": None},
                "container": {
                    "id": "",
                    "positionInParent": {
                        "position": 1,
                    },
                },
                "positionInContainer": {
                    "position": standards_puck.get_position_of_pin(
                        StandardsPin(capillary=capillary, contents=None)
                    ),
                },
            },
            "experiment_definition": {
                "name": "Empty Capillary",
                "id": "",
                "data": data,
            },
        },
    )


def air_auxiliary_scan(
    instrument_session: str, time_per_pdf: float, q_max: Q_MAX_OPTIONS
) -> dict[str, Any]:
    return {
        "instrument_session": instrument_session,
        "pin": None,
        "time_per_pdf": time_per_pdf,
        "q_max": q_max,
        "required_temperatures": None,
        "temperatures_to_run": None,
        "kind": AuxiliaryScanType.AIR,
    }


def empty_capillary_auxiliary_scan(
    instrument_session: str,
    time_per_pdf: float,
    q_max: Q_MAX_OPTIONS,
    required_temperatures: set[int] | None,
    capillary: STANDARD_CAPILLARY,
) -> dict[str, Any]:
    return {
        "instrument_session": instrument_session,
        "pin": {
            "capillary": capillary,
            "contents": None,
        },
        "time_per_pdf": time_per_pdf,
        "q_max": q_max,
        "required_temperatures": required_temperatures,
        "temperatures_to_run": get_efficient_temperatures(required_temperatures)
        if required_temperatures
        else None,
        "kind": AuxiliaryScanType.EMPTY_CAPILLARY,
    }


def standard_sample_task(
    task_id: str,
    instrument_session: str,
    time_per_pdf: float,
    q_max: Q_MAX_OPTIONS,
    capillary: STANDARD_CAPILLARY,
    contents: STANDARD_SAMPLE,
    standards_puck: StandardsPuck,
    required_empty_capillaries: list[dict[str, Any]],
) -> dict[str, Any]:

    return create_task_dict(
        task_id,
        {
            "name": f"{contents} {capillary} - Standard Sample",
            "instrument_session": instrument_session,
            "sample": {
                "name": f"{contents} {capillary}",
                "id": "",
                "data": {"capillary": capillary, "composition": contents},
                "container": {
                    "id": "",
                    "positionInParent": {
                        "position": 1,
                    },
                },
                "positionInContainer": {
                    "position": standards_puck.get_position_of_pin(
                        StandardsPin(capillary=capillary, contents=contents)
                    ),
                },
            },
            "experiment_definition": {
                "name": "Standard Sample",
                "id": "",
                "data": {
                    "time_per_pdf": time_per_pdf,
                    "q_max": q_max,
                    "required_auxiliary_scans": [
                        air_auxiliary_scan(instrument_session, time_per_pdf, q_max)
                    ]
                    + required_empty_capillaries,
                },
            },
        },
    )


@pytest.fixture
async def queue_with_i15_1_plugin(
    i15_1_tasks: list[Task], background_not_found_in_tiled: MagicMock
):
    queue = TaskQueue(plugin=I151Plugin(), broadcaster=Broadcaster())

    await queue.add_tasks(i15_1_tasks)
    await queue.resume_queue()
    return queue


@pytest.fixture()
def background_found_in_tiled():
    with patch(
        "daq_queuing_service.plugins.i15_1.i15_1_plugin.get_suitable_tiled_scan",
        MagicMock(
            return_value=TiledAuxiliary(
                instrument_session="cm12345-1",
                tiled_id="fake_tiled_id",
                pin=StandardsPin(capillary="fq1.0", contents=None),
                time_per_pdf=5,
                filepath=Path(""),
                instrument_session_directory=Path(""),
                filename="",
                q_max=25,
            )
        ),
    ) as mock_get_suitable_tiled_background:
        yield mock_get_suitable_tiled_background


@pytest.fixture()
def background_not_found_in_tiled():
    with patch(
        "daq_queuing_service.plugins.i15_1.i15_1_plugin.get_suitable_tiled_scan",
        return_value=None,
    ) as mock_get_suitable_tiled_background:
        yield mock_get_suitable_tiled_background


@pytest.fixture
def i15_1_plugin():
    plugin = I151Plugin()
    plugin._tiled_client = MagicMock()
    return plugin


def test_given_sample_name_in_correct_format_then_correct_sample_loaded():
    experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name=" ", id="", data={"time_per_pdf": 100, "q_max": 30}
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert tasks[0].name == "robot_load"
    assert tasks[0].params["position"] == 2
    assert tasks[0].params["puck"] == 2


def test_centre_sample_at_room_temperature_uses_correct_params_from_queue_params(
    queue_params: QueueParameters,
):
    experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name=" ", id="", data={"time_per_pdf": 100, "q_max": 30}
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    centring_params = queue_params.room_temperature_centring_params
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert tasks[2].name == "centre_sample"
    assert tasks[2].params == {
        "start_z": centring_params.start_z,
        "end_z": centring_params.end_z,
        "steps": 270,
        "exposure_time": centring_params.exposure_time_per_frame_s,
        "metadata": {
            "experiment_definition": ExperimentDefinition(
                name=" ", id="", data={"time_per_pdf": 100, "q_max": 30}
            ),
            "sample": make_sample("test_8_1", ""),
        },
    }


def test_centre_sample_with_blower_uses_correct_params_from_queue_params(
    queue_params: QueueParameters,
):
    experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name=" ",
            id="",
            data={
                "list_of_temperatures": [100, 120],
                "time_per_pdf": 100,
                "settle_time": 5,
                "ramp_rate": 10,
                "q_max": 30,
            },
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert tasks[2].name == "centre_sample"
    assert tasks[2].params == {
        "start_z": queue_params.blower_centring_params.start_z,
        "end_z": queue_params.blower_centring_params.end_z,
        "steps": 150,
        "exposure_time": queue_params.blower_centring_params.exposure_time_per_frame_s,
        "metadata": {
            "experiment_definition": ExperimentDefinition(
                name=" ",
                id="",
                data={
                    "list_of_temperatures": [100, 120],
                    "time_per_pdf": 100,
                    "settle_time": 5,
                    "ramp_rate": 10,
                    "q_max": 30,
                },
            ),
            "sample": make_sample("test_8_1", ""),
        },
    }


def test_session_and_number_of_tasks_per_experiment_is_expected():
    experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name=" ", id="", data={"time_per_pdf": 100, "q_max": 30}
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert len(tasks) == 6
    for task in tasks:
        assert task.instrument_session == "cm12345-1"


def test_experiment_with_correct_experiment_type_are_converted():
    experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name="run_full_collection", id="", data={"time_per_pdf": 100, "q_max": 30}
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    task = TaskWithPosition(
        experiment=experiment,
        id="1",
        status=Status.QUEUED,
        blueapi_calls=[],
        position=None,
        kind=TaskKind.EXPERIMENT,
        user=None,
        runtime=None,
        estimated_runtime=100,
    )
    call_list = I151Plugin().construct_blueapi_calls([task], [], [])
    assert len(call_list) == 6


def test_experiment_with_no_temperatures_runs_a_room_temperature_collection():
    experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name="", id="", data={"time_per_pdf": 100, "q_max": 30}
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert tasks[4].name == "data_collection"
    assert tasks[4].params["full_collection_time"] == 100
    assert tasks[4].params["exposure_time_per_frame"] == 1.0
    assert tasks[4].params["scan_type"] == ScanType.DATA_COLLECTION
    assert tasks[4].params["metadata"] == {
        "experiment_definition": ExperimentDefinition(
            name="", id="", data={"time_per_pdf": 100, "q_max": 30}
        ),
        "sample": make_sample("test_8_1", ""),
    }


def test_experiment_with_temperatures_runs_a_blower_collection():
    experiment_definition = ExperimentDefinition(
        name="",
        id="",
        data={
            "list_of_temperatures": [100, 120],
            "time_per_pdf": 100,
            "settle_time": 5,
            "ramp_rate": 10,
            "q_max": 30,
        },
    )

    experiment = Experiment(
        name="test_experiment",
        experiment_definition=experiment_definition,
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert tasks[4].name == "blower_collection"
    assert tasks[4].params["time_per_collection"] == 100
    assert tasks[4].params["exposure_time_per_frame"] == 1.0
    assert tasks[4].params["ramp_rate_c_per_min"] == 10
    assert tasks[4].params["settle_time"] == 5
    assert tasks[4].params["temperatures_celsius"] == [100, 120]
    assert tasks[4].params["scan_type"] == ScanType.DATA_COLLECTION
    assert tasks[4].params["metadata"] == {
        "experiment_definition": experiment_definition,
        "sample": make_sample("test_8_1", ""),
    }


def test_experiment_with_no_sample_converts_to_air_scan():
    experiment_definition = ExperimentDefinition(
        name="",
        id="",
        data={"time_per_pdf": 100, "q_max": 30},
    )

    experiment = Experiment(
        name="test_experiment",
        experiment_definition=experiment_definition,
        sample=None,
        instrument_session="cm12345-1",
    )
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert len(tasks) == 3
    assert tasks[0].name == "robot_unload"
    assert tasks[1].name == "wait_for_beam"
    assert tasks[2].name == "data_collection"
    assert tasks[2].params == {
        "full_collection_time": 100,
        "exposure_time_per_frame": 1.0,
        "q_max": 30,
        "scan_type": ScanType.DATA_COLLECTION,
        "metadata": {
            "sample": None,
            "experiment_definition": ExperimentDefinition(
                name="", id="", data={"time_per_pdf": 100, "q_max": 30}
            ),
        },
    }


def test_wait_for_beam_plans_added_by_plugin():
    experiment_definition = ExperimentDefinition(
        name="",
        id="",
        data={
            "list_of_temperatures": [100, 120],
            "time_per_pdf": 100,
            "settle_time": 5,
            "ramp_rate": 10,
            "q_max": 30,
        },
    )

    experiment = Experiment(
        name="test_experiment",
        experiment_definition=experiment_definition,
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = I151Plugin()._construct_blueapi_tasks_from_experiment(experiment, "id")
    for i in (1, 3):
        assert tasks[i].name == "wait_for_beam"


def test_tiled_backgrounds_added_to_metadata_if_present():
    plugin = I151Plugin()
    plugin._tiled_auxiliary_scans["id"] = {
        AuxiliaryScanType.EMPTY_CAPILLARY: TiledAuxiliary(
            instrument_session="cm12345-1",
            tiled_id="tiled_id",
            pin=StandardsPin(capillary="bs1.5", contents=None),
            time_per_pdf=1,
            filepath=Path(""),
            instrument_session_directory=Path(""),
            filename="",
            q_max=30,
        )
    }
    experiment_definition = ExperimentDefinition(
        name="",
        id="",
        data={"time_per_pdf": 100, "q_max": 30},
    )

    experiment = Experiment(
        name="test_experiment",
        experiment_definition=experiment_definition,
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = plugin._construct_blueapi_tasks_from_experiment(experiment, "id")
    assert tasks[4].params["metadata"] == {
        "experiment_definition": experiment_definition,
        "sample": make_sample("test_8_1", ""),
        "auxiliary_scans": {
            AuxiliaryScanType.EMPTY_CAPILLARY: TiledAuxiliary(
                instrument_session="cm12345-1",
                pin=StandardsPin(capillary="bs1.5", contents=None),
                time_per_pdf=1,
                tiled_id="tiled_id",
                filepath=Path(""),
                instrument_session_directory=Path(""),
                filename="",
                q_max=30,
            ),
        },
    }


def test_mix_of_experiments_with_correct_experiment_type_are_converted():
    good_experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name="run_full_collection", id="", data={"time_per_pdf": 100, "q_max": 30}
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    good_task = TaskWithPosition(
        experiment=good_experiment,
        id="1",
        status=Status.QUEUED,
        blueapi_calls=[],
        position=None,
        kind=TaskKind.EXPERIMENT,
        user=None,
        runtime=None,
        estimated_runtime=100,
    )

    class BadExperiment:
        instrument_session = "cm12345-1"

    bad_task = deepcopy(good_task)
    bad_task.experiment = BadExperiment()  # type: ignore
    plan_task = deepcopy(good_task)
    plan_task.experiment = TaskRequest(name="", instrument_session="")
    plan_task.kind = TaskKind.PLAN
    tasks = [good_task, bad_task, plan_task, good_task]
    call_list = I151Plugin().construct_blueapi_calls(tasks, [], [])
    assert len(call_list) == 13


def test_if_no_background_found_in_tiled_then_background_scan_added_to_tasks(
    background_not_found_in_tiled: MagicMock, standards_puck: StandardsPuck
):
    plugin = I151Plugin()
    experiment = Experiment(
        name="test_experiment",
        experiment_definition=ExperimentDefinition(
            name="run_full_collection", id="", data={"time_per_pdf": 100, "q_max": 40}
        ),
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    task = Task(
        experiment=experiment,
        id="1",
    )
    tasks = plugin.pre_process(None, [task], [], [])
    assert len(tasks) == 4
    assert tasks[0].model_dump() == air_task(tasks[0].id, "cm12345-1", 100.0, 40)
    assert tasks[1].model_dump() == empty_capillary_task(
        tasks[1].id, "cm12345-1", 100.0, 40, None, "fq1.0", standards_puck
    )
    assert tasks[2].model_dump() == standard_sample_task(
        tasks[2].id,
        "cm12345-1",
        100.0,
        40,
        "fq1.0",
        "Silicon",
        standards_puck,
        [empty_capillary_auxiliary_scan("cm12345-1", 100.0, 40, None, "fq1.0")],
    )

    assert list(plugin._tiled_auxiliary_scans.values()) == [{}, {}, {}, {}]


def test_add_required_background_scans_does_not_add_the_same_background_twice(
    i15_1_plugin: I151Plugin,
    i15_1_tasks: list[Task],
    background_not_found_in_tiled: MagicMock,
):
    bg_1 = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=None,
        time_per_pdf=5,
        q_max=30,
    )
    bg_2 = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary="bs1.0", contents=None),
        time_per_pdf=10,
        q_max=25,
    )
    bg_3 = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary="fq1.0", contents=None),
        time_per_pdf=15,
        q_max=35,
    )

    def fake_get_required_auxiliary_scans(self: I151Plugin, experiment: Experiment):
        # Get the same background scans every other experiment
        # Only one of each background should be added
        assert experiment.sample
        if int(experiment.sample.id) % 2 == 0:
            return [bg_1, bg_2]
        else:
            return [bg_3]

    assert len(i15_1_tasks) == 5
    with patch(
        "daq_queuing_service.plugins.i15_1.i15_1_plugin.I151Plugin._get_required_auxiliary_scans",
        fake_get_required_auxiliary_scans,
    ):
        new_tasks = i15_1_plugin._add_required_auxiliary_scans(None, i15_1_tasks)

    assert len(new_tasks) == 8

    assert_tasks_equal(
        new_tasks[0],
        Task(
            experiment=I151Plugin()._construct_auxiliary_experiment(
                bg_1, instrument_session="cm12345-1"
            ),
        ),
    )
    assert_tasks_equal(
        new_tasks[1],
        Task(
            experiment=I151Plugin()._construct_auxiliary_experiment(
                bg_2, instrument_session="cm12345-1"
            ),
        ),
    )
    # This one placed before the task that requires it
    assert_tasks_equal(
        new_tasks[3],
        Task(
            experiment=I151Plugin()._construct_auxiliary_experiment(
                bg_3, instrument_session="cm12345-1"
            ),
        ),
    )


def test_add_required_background_scans_combines_similar_background_requirements(
    i15_1_plugin: I151Plugin,
    i15_1_tasks: list[Task],
    background_not_found_in_tiled: MagicMock,
):

    assert len(i15_1_tasks) == 5
    new_tasks = i15_1_plugin._add_required_auxiliary_scans(None, i15_1_tasks)
    assert len(new_tasks) == 9
    assert (
        isinstance(new_tasks[0].experiment, Experiment)
        and new_tasks[0].experiment.sample is None
    )
    assert (
        isinstance(new_tasks[1].experiment, Experiment)
        and new_tasks[1].experiment.sample
        and new_tasks[1].experiment.sample.name == "Empty fq1.0"
    )
    assert (
        isinstance(new_tasks[2].experiment, Experiment)
        and new_tasks[2].experiment.sample
        and new_tasks[2].experiment.sample.name == "Empty fq1.0"
    )
    assert (
        isinstance(new_tasks[3].experiment, Experiment)
        and new_tasks[3].experiment.sample
        and new_tasks[3].experiment.sample.name == "Silicon fq1.0"
    )
    # Should have the maximum time_per_pdf of i15_1_tasks
    assert new_tasks[0].experiment.experiment_definition.data["time_per_pdf"] == 25
    assert new_tasks[1].experiment.experiment_definition.data["time_per_pdf"] == 25
    assert new_tasks[2].experiment.experiment_definition.data["time_per_pdf"] == 20
    assert new_tasks[3].experiment.experiment_definition.data["time_per_pdf"] == 25
    # This one isn't a temperature experiment so needs a separate empty capillary


def test_same_experiment_in_different_instrument_sessions_will_add_backgrounds_in_each(
    i15_1_plugin: I151Plugin,
    i15_1_tasks: list[Task],
    background_not_found_in_tiled: MagicMock,
    standards_puck: StandardsPuck,
):
    i15_1_tasks[1].experiment.instrument_session = "different"
    i15_1_tasks[2].experiment.instrument_session = "also_different"

    assert len(i15_1_tasks) == 5

    new_tasks = i15_1_plugin._add_required_auxiliary_scans(None, i15_1_tasks)

    assert len(new_tasks) == 15

    assert new_tasks[0].model_dump() == air_task(new_tasks[0].id, "cm12345-1", 25.0, 40)
    assert new_tasks[1].model_dump() == empty_capillary_task(
        new_tasks[1].id,
        "cm12345-1",
        25.0,
        30,
        [0, 20, 400, 420],
        "fq1.0",
        standards_puck,
    )
    assert new_tasks[2].model_dump() == empty_capillary_task(
        new_tasks[2].id, "cm12345-1", 20.0, 40, None, "fq1.0", standards_puck
    )
    assert new_tasks[3].model_dump() == standard_sample_task(
        new_tasks[3].id,
        "cm12345-1",
        25.0,
        40,
        "fq1.0",
        "Silicon",
        standards_puck,
        [
            empty_capillary_auxiliary_scan(
                "cm12345-1", 25.0, 30, {0, 20, 400, 420}, "fq1.0"
            ),
            empty_capillary_auxiliary_scan("cm12345-1", 20.0, 40, None, "fq1.0"),
        ],
    )

    assert new_tasks[5].model_dump() == air_task(new_tasks[5].id, "different", 10.0, 25)
    assert new_tasks[6].model_dump() == empty_capillary_task(
        new_tasks[6].id, "different", 10.0, 25, [110], "fq1.0", standards_puck
    )
    assert new_tasks[7].model_dump() == standard_sample_task(
        new_tasks[7].id,
        "different",
        10.0,
        25,
        "fq1.0",
        "Silicon",
        standards_puck,
        [empty_capillary_auxiliary_scan("different", 10.0, 25, {100, 120}, "fq1.0")],
    )

    assert new_tasks[9].model_dump() == air_task(
        new_tasks[9].id, "also_different", 10.0, 35
    )
    assert new_tasks[10].model_dump() == empty_capillary_task(
        new_tasks[10].id,
        "also_different",
        10.0,
        35,
        [200, 220],
        "fq1.0",
        standards_puck,
    )
    assert new_tasks[11].model_dump() == standard_sample_task(
        new_tasks[11].id,
        "also_different",
        10.0,
        35,
        "fq1.0",
        "Silicon",
        standards_puck,
        [
            empty_capillary_auxiliary_scan(
                "also_different", 10.0, 35, {200, 220}, "fq1.0"
            )
        ],
    )


def test_add_required_background_scans_if_found_in_tiled_then_no_background_added(
    i15_1_plugin: I151Plugin,
    i15_1_tasks: list[Task],
    background_found_in_tiled: MagicMock,
):
    assert i15_1_plugin._tiled_auxiliary_scans == {}

    tasks_after = i15_1_plugin._add_required_auxiliary_scans(None, i15_1_tasks)

    assert tasks_after == i15_1_tasks
    # Tiled backgrounds info should be saved in state
    assert len(i15_1_plugin._tiled_auxiliary_scans.keys()) == 5
    assert i15_1_plugin._tiled_auxiliary_scans == {
        task.id: {
            AuxiliaryScanType.EMPTY_CAPILLARY: TiledAuxiliary(
                instrument_session="cm12345-1",
                pin=StandardsPin(capillary="fq1.0", contents=None),
                time_per_pdf=5,
                tiled_id="fake_tiled_id",
                filepath=Path(""),
                instrument_session_directory=Path(""),
                filename="",
                q_max=25,
            )
        }
        for task in i15_1_tasks
    }


async def test_auxiliary_scans_have_their_own_required_tiled_auxiliaries_added_to_data(
    queue_with_i15_1_plugin: TaskQueue,
    queue_params: QueueParameters,
    background_not_found_in_tiled: MagicMock,
):
    queue_params.do_wait_for_beam = False
    queue_params.do_robot_load = False
    queue = await queue_with_i15_1_plugin.get_queue()
    assert [task.experiment.experiment_definition.name for task in queue[:4]] == [  # type: ignore
        # Auxiliaries added to queue
        ScanType.AIR,
        ScanType.EMPTY_CAPILLARY,
        ScanType.EMPTY_CAPILLARY,
        ScanType.STANDARD_SAMPLE,
    ]

    air_scan = await queue_with_i15_1_plugin.get_next_call_once_available()
    air_scan.put_in_progress()

    air_tiled_scan = TiledAuxiliary(
        instrument_session="cm12345-1",
        tiled_id="fake_tiled_id",
        pin=None,
        time_per_pdf=25,
        q_max=40,
        filepath=Path(""),
        instrument_session_directory=Path(""),
        filename="air_scan.nxs",
    )

    def background_in_tiled_if_air(
        _,
        required_auxiliary: AuxiliaryScan,
        __,  # type:ignore
    ) -> TiledAuxiliary | None:
        if required_auxiliary.kind == AuxiliaryScanType.AIR:
            return air_tiled_scan

    background_not_found_in_tiled.side_effect = background_in_tiled_if_air

    await queue_with_i15_1_plugin.complete_call(
        air_scan, TaskResult(outcome="success", result=None, type="None")
    )

    queue = await queue_with_i15_1_plugin.get_queue()

    assert [task.experiment.experiment_definition.name for task in queue[:3]] == [  # type: ignore
        ScanType.EMPTY_CAPILLARY,
        ScanType.EMPTY_CAPILLARY,
        ScanType.STANDARD_SAMPLE,
    ]
    plugin = queue_with_i15_1_plugin._plugin
    assert isinstance(plugin, I151Plugin)
    for task in queue:
        assert (
            plugin._tiled_auxiliary_scans[task.id][AuxiliaryScanType.AIR]
            == air_tiled_scan
        )
        assert any(
            "metadata" in call.task_request.params
            and "auxiliary_scans" in call.task_request.params["metadata"]
            and call.task_request.params["metadata"]["auxiliary_scans"]
            == {AuxiliaryScanType.AIR: air_tiled_scan.model_dump()}
            for call in task.blueapi_calls
        )


async def test_queue_with_i15_1_plugin_can_sync(queue_with_i15_1_plugin: TaskQueue):
    for i, task in enumerate(queue_with_i15_1_plugin._tasks.values()):
        task.experiment.instrument_session = str(i)
    first_task = await queue_with_i15_1_plugin.get_task_by_position(0)
    assert first_task
    await queue_with_i15_1_plugin.move_task(first_task.id, 2)
    call = await queue_with_i15_1_plugin.get_next_call_once_available()
    await queue_with_i15_1_plugin.return_call_to_queue(call)


def test__ensure_background_in_queue_or_tiled_returns_if_suitable_already_queued(
    i15_1_plugin: I151Plugin, background_not_found_in_tiled: MagicMock
):
    required_auxiliary = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary="fq1.0", contents=None),
        time_per_pdf=25,
        q_max=30,
    )
    new_task, auxiliary_scan = make_background_task("fq1.0", 25, 30)
    new_tasks = [new_task]
    auxiliary_scans = {
        0: QueuedAuxiliary(index=0, auxiliary=auxiliary_scan, task_id=new_tasks[0].id)
    }
    result, queued_auxiliary_tasks = i15_1_plugin._ensure_auxiliary_in_queue_or_tiled(
        required_auxiliary, auxiliary_scans, None, new_tasks, "task_id", "cm12345-1"
    )
    assert auxiliary_scans == queued_auxiliary_tasks
    assert result == new_tasks


def test__ensure_background_in_queue_or_tiled_returns_if_current_task_is_suitable(
    i15_1_plugin: I151Plugin,
):
    background = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary="fq1.0", contents=None),
        time_per_pdf=25,
        q_max=40,
    )

    current_task = make_background_task("fq1.0", 25, q_max=40)[0]

    current_task.blueapi_calls = i15_1_plugin.construct_blueapi_calls(
        [TaskWithPosition.from_task(current_task)], [], []
    )
    new_tasks: list[Task] = []
    result = i15_1_plugin._ensure_auxiliary_in_queue_or_tiled(
        background,
        {},
        TaskWithPosition.from_task(current_task),
        new_tasks,
        "task_id",
        "cm12345-1",
    )
    assert result == ([], {})


def test__ensure_background_in_queue_or_tiled_modifies_queued_background_if_possible(
    i15_1_plugin: I151Plugin, background_not_found_in_tiled: MagicMock
):
    background = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary="fq1.0", contents=None),
        time_per_pdf=25,
        q_max=40,
    )
    current_task = TaskWithPosition.from_task(make_background_task("fq1.0", 25, 40)[0])

    # Current task is suitable but not a background
    assert isinstance(current_task.experiment, Experiment)
    current_task.experiment.experiment_definition.name = "Not a background"
    new_task, queued_auxiliary = make_background_task("fq1.0", 10, 30)
    queued_auxiliaries = 1
    new_tasks = [new_task]
    queued_auxiliaries = {
        0: QueuedAuxiliary(auxiliary=queued_auxiliary, index=0, task_id=new_tasks[0].id)
    }
    result, _ = i15_1_plugin._ensure_auxiliary_in_queue_or_tiled(
        background,
        queued_auxiliaries,
        current_task,
        new_tasks,
        "task_id",
        "cm12345-1",
    )
    assert len(result) == 1
    assert_tasks_equal(result[0], make_background_task("fq1.0", 25, 40)[0])


def test__ensure_background_in_queue_or_tiled_adds_background_if_none_suitable_in_queue(
    i15_1_plugin: I151Plugin,
    background_not_found_in_tiled: MagicMock,
):
    background = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary="fq1.0", contents=None),
        time_per_pdf=25,
        q_max=35,
    )
    result, _ = i15_1_plugin._ensure_auxiliary_in_queue_or_tiled(
        background, {}, None, [], "task_id", "cm12345-1"
    )
    assert len(result) == 1
    assert_tasks_equal(result[0], make_background_task("fq1.0", 25, 35)[0])


def test__ensure_background_in_queue_or_tiled_saves_tiled_info_if_exists(
    i15_1_plugin: I151Plugin,
    background_found_in_tiled: MagicMock,
):
    i15_1_plugin._tiled_auxiliary_scans["task_id"] = {}
    background = AuxiliaryScan(
        instrument_session="cm12345-1",
        pin=StandardsPin(capillary="fq1.0", contents=None),
        time_per_pdf=25,
        q_max=35,
    )
    result, _ = i15_1_plugin._ensure_auxiliary_in_queue_or_tiled(
        background, {}, None, [], "task_id", "cm12345-1"
    )
    assert len(result) == 0
    assert i15_1_plugin._tiled_auxiliary_scans == {
        "task_id": {
            AuxiliaryScanType.EMPTY_CAPILLARY: TiledAuxiliary(
                instrument_session="cm12345-1",
                pin=StandardsPin(capillary="fq1.0", contents=None),
                time_per_pdf=5,
                tiled_id="fake_tiled_id",
                filepath=Path(""),
                instrument_session_directory=Path(""),
                filename="",
                q_max=25,
            )
        }
    }


@pytest.mark.parametrize(
    "index, expected_scan_type",
    [  # 0 is robot_unload
        # 1 is wait_for_beam
        (2, ScanType.AIR),
        # 3 is robot load
        # 4 is wait_for_beam
        (5, ScanType.EMPTY_CAPILLARY),
        # 6 is robot unload
        # etc
        (9, ScanType.EMPTY_CAPILLARY),
        (15, ScanType.STANDARD_SAMPLE),
        (21, ScanType.DATA_COLLECTION),
    ],
)
async def test_queued_data_collections_have_correct_scan_type_parameter(
    index: int, expected_scan_type: ScanType, queue_with_i15_1_plugin: TaskQueue
):
    blueapi_calls = await queue_with_i15_1_plugin.get_call_queue()
    assert blueapi_calls[index].task_request.params["scan_type"] == expected_scan_type


def test_i15_1_tasks_can_be_serialised():
    plugin = I151Plugin()
    plugin._tiled_auxiliary_scans["id"] = {
        AuxiliaryScanType.EMPTY_CAPILLARY: TiledAuxiliary(
            instrument_session="cm12345-1",
            tiled_id="tiled_id",
            pin=StandardsPin(capillary="bs1.0", contents=None),
            time_per_pdf=1,
            filepath=Path(""),
            instrument_session_directory=Path(""),
            filename="",
            q_max=35,
        )
    }
    experiment_definition = ExperimentDefinition(
        name="",
        id="",
        data={"time_per_pdf": 100, "q_max": 25},
    )

    experiment = Experiment(
        name="test_experiment",
        experiment_definition=experiment_definition,
        sample=make_sample("test_8_1", ""),
        instrument_session="cm12345-1",
    )
    tasks = plugin._construct_blueapi_tasks_from_experiment(experiment, "id")
    serialised = serialise(tasks)
    json.dumps(serialised)


def test_i15_1_plugin_does_not_pause_queue_if_sample_not_found_error():
    plugin = I151Plugin()
    should_pause = plugin.pause_on_fail_blueapi_call(
        MagicMock(),
        [
            TaskError(
                type="",
                message="Robot load failed, no sample found at puck 1, position 15",
            )
        ],
    )
    assert should_pause is False


def test_no_auxiliary_scans_added_if_turned_off_in_queue_params(
    i15_1_tasks: list[Task],
    background_not_found_in_tiled: MagicMock,
    queue_params: QueueParameters,
):
    queue_params.add_auxiliary_scans = False
    task = i15_1_tasks[0]
    new_tasks = I151Plugin().pre_process(None, [task], [], [])
    assert len(new_tasks) == 1
    assert new_tasks == [task]


def test_no_robot_load_queued_if_turned_off_in_queue_params(
    i15_1_tasks: list[Task], queue_params: QueueParameters
):
    queue_params.add_auxiliary_scans = False
    queue_params.do_robot_load = False

    blueapi_calls = I151Plugin().construct_blueapi_calls(
        [TaskWithPosition.from_task(i15_1_tasks[0])], [], []
    )
    assert not any(call.task_request.name == "robot_load" for call in blueapi_calls)
    assert not any(call.task_request.name == "robot_unload" for call in blueapi_calls)


def test_no_centring_queued_if_turned_off_in_queue_params(
    i15_1_tasks: list[Task], queue_params: QueueParameters
):
    queue_params.add_auxiliary_scans = False
    queue_params.do_centring = False

    blueapi_calls = I151Plugin().construct_blueapi_calls(
        [TaskWithPosition.from_task(i15_1_tasks[0])], [], []
    )
    assert not any(call.task_request.name == "centre_sample" for call in blueapi_calls)
    wait_for_beams = [
        call for call in blueapi_calls if call.task_request.name == "wait_for_beam"
    ]
    assert len(wait_for_beams) == 1  # Just before data collection


def test_no_wait_for_beam_queued_if_turned_off_in_queue_params(
    i15_1_tasks: list[Task], queue_params: QueueParameters
):
    queue_params.add_auxiliary_scans = False
    queue_params.do_wait_for_beam = False

    blueapi_calls = I151Plugin().construct_blueapi_calls(
        [TaskWithPosition.from_task(i15_1_tasks[0])], [], []
    )
    assert not any(call.task_request.name == "wait_for_beam" for call in blueapi_calls)


async def test_if_moving_a_task_then_auxiliaries_move_with_it_and_are_not_duplicated(
    queue_with_i15_1_plugin: TaskQueue,
):
    queue = await queue_with_i15_1_plugin.get_queue()

    assert len(queue) == 9
    assert [task.experiment.experiment_definition.name for task in queue[:5]] == [  # type: ignore
        # Auxiliaries added to queue
        ScanType.AIR,
        ScanType.EMPTY_CAPILLARY,
        ScanType.EMPTY_CAPILLARY,
        ScanType.STANDARD_SAMPLE,
        "experiment_1",
    ]

    last_task_id = queue[-1].id
    await queue_with_i15_1_plugin.move_task(last_task_id, 0)
    queue = await queue_with_i15_1_plugin.get_queue()

    assert len(queue) == 9
    assert [task.experiment.experiment_definition.name for task in queue[:5]] == [  # type: ignore
        # Auxiliaries still first
        ScanType.AIR,
        ScanType.EMPTY_CAPILLARY,
        ScanType.EMPTY_CAPILLARY,
        ScanType.STANDARD_SAMPLE,
        "experiment_5",
    ]


async def test_standard_sample_does_not_get_queued_again_when_it_goes_to_in_progress(
    queue_with_i15_1_plugin: TaskQueue, background_not_found_in_tiled: MagicMock
):
    queue_with_i15_1_plugin._queue = queue_with_i15_1_plugin._queue[:5]
    air_tiled_scan = TiledAuxiliary(
        instrument_session="cm12345-1",
        tiled_id="fake_tiled_id",
        pin=None,
        time_per_pdf=25,
        q_max=40,
        filepath=Path(""),
        instrument_session_directory=Path(""),
        filename="air_scan.nxs",
    )

    empty_capillary_tiled_scan = TiledAuxiliary(
        instrument_session="cm12345-1",
        tiled_id="fake_tiled_id",
        pin=StandardsPin(capillary="fq1.0", contents=None),
        time_per_pdf=25,
        q_max=40,
        filepath=Path(""),
        instrument_session_directory=Path(""),
        filename="empty_capillary_scan.nxs",
        list_of_temperatures=[0, 20, 200, 300, 400, 500],
        requires=[air_tiled_scan],
    )

    def background_in_tiled_if_air_or_empty(
        _,
        required_auxiliary: AuxiliaryScan,
        __,  # type:ignore
    ) -> TiledAuxiliary | None:
        if required_auxiliary.kind == AuxiliaryScanType.AIR:
            return air_tiled_scan
        if required_auxiliary.kind == AuxiliaryScanType.EMPTY_CAPILLARY:
            return empty_capillary_tiled_scan

    background_not_found_in_tiled.side_effect = background_in_tiled_if_air_or_empty

    assert isinstance(queue_with_i15_1_plugin._plugin, I151Plugin)
    await queue_with_i15_1_plugin.sync()

    first_task = await queue_with_i15_1_plugin.get_task_by_position(0)

    assert (
        first_task
        and isinstance(first_task.experiment, Experiment)
        and first_task.experiment.experiment_definition.name
        == AuxiliaryScanType.STANDARD_SAMPLE
    )

    await queue_with_i15_1_plugin.sync()

    assert len(queue_with_i15_1_plugin._queue) == 2
    assert (
        queue_with_i15_1_plugin._call_queue[0].parent_task_id
        in queue_with_i15_1_plugin._queue
    )

    # Put standard sample task in progress
    await queue_with_i15_1_plugin.get_next_call_once_available()

    assert len(queue_with_i15_1_plugin._queue) == 2
