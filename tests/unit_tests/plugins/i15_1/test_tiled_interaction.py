import logging
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from daq_config_server.models.i15_1 import QueueParameters
from daq_config_server.models.i15_1.standards_puck import StandardsPin
from pytest import LogCaptureFixture
from tiled.queries import Comparison, Eq, In, KeyPresent

from daq_queuing_service.plugins.i15_1.auxiliary import (
    AuxiliaryScan,
    AuxiliaryScanType,
    TiledAuxiliary,
)
from daq_queuing_service.plugins.i15_1.tiled_interaction import (
    construct_tiled_auxiliary,
    get_suitable_tiled_scan,
)


@pytest.fixture(autouse=True)
def mock_current_time():
    with patch(
        "daq_queuing_service.plugins.i15_1.tiled_interaction.time.time", return_value=30
    ) as mock_current_time:
        yield mock_current_time


@pytest.fixture
def fake_tiled_contents() -> dict[str, Any]:
    result_1 = MagicMock()
    result_1.metadata = {
        "start": {
            "time": 1,
            "experiment_definition": {"data": {"time_per_pdf": 25, "q_max": 35}},
            "sample_info": None,
            "data_session_directory": "/path/to/data/2026/cm12345-1",
            "scan_file": "i15-1-10000",
            "scan_type": "Air",
        }
    }
    result_2 = MagicMock()
    result_2.metadata = {
        "start": {
            "time": 2,
            "experiment_definition": {"data": {"time_per_pdf": 9, "q_max": 30}},
            "sample_info": {"data": {"capillary": "fq1.0"}},
            "data_session_directory": "/path/to/data/2026/cm12345-1",
            "scan_file": "i15-1-10002",
            "scan_type": "Empty Capillary",
            "auxiliary_scans": {
                AuxiliaryScanType.AIR.value: {
                    "instrument_session": "cm12345-1",
                    "pin": None,
                    "time_per_pdf": 25.0,
                    "list_of_temperatures": None,
                    "tiled_id": "tiled_id_1",
                    "filename": "i15-1-10000.nxs",
                    "instrument_session_directory": "/path/to/data/2026/cm12345-1",
                    "filepath": "/path/to/data/2026/cm12345-1/i15-1-10000.nxs",
                }
            },
        }
    }
    result_3 = MagicMock()
    result_3.metadata = {
        "start": {
            "time": 5,
            "experiment_definition": {"data": {"time_per_pdf": 12, "q_max": 25}},
            "sample_info": {"data": {"capillary": "fq1.0"}},
            "data_session_directory": "/path/to/data/2026/cm12345-1",
            "scan_file": "i15-1-10003",
            "scan_type": "Empty Capillary",
            "auxiliary_scans": {
                AuxiliaryScanType.AIR.value: {
                    "instrument_session": "cm12345-1",
                    "pin": None,
                    "time_per_pdf": 25.0,
                    "list_of_temperatures": None,
                    "tiled_id": "tiled_id_1",
                    "filename": "i15-1-10000.nxs",
                    "instrument_session_directory": "/path/to/data/2026/cm12345-1",
                    "filepath": "/path/to/data/2026/cm12345-1/i15-1-10000.nxs",
                }
            },
        }
    }
    result_4 = MagicMock()
    result_4.metadata = {
        "start": {
            "time": 10,
            "experiment_definition": {"data": {"time_per_pdf": 11, "q_max": 35}},
            "sample_info": {"data": {"capillary": "fq1.0"}},
            "data_session_directory": "/path/to/data/2026/cm12345-1",
            "scan_file": "i15-1-10001",
            "scan_type": "Empty Capillary",
            "auxiliary_scans": {
                AuxiliaryScanType.AIR.value: {
                    "instrument_session": "cm12345-1",
                    "pin": None,
                    "time_per_pdf": 25.0,
                    "list_of_temperatures": None,
                    "tiled_id": "tiled_id_1",
                    "filename": "i15-1-10000.nxs",
                    "instrument_session_directory": "/path/to/data/2026/cm12345-1",
                    "filepath": "/path/to/data/2026/cm12345-1/i15-1-10000.nxs",
                }
            },
        }
    }
    result_5 = MagicMock()
    result_5.metadata = {
        "start": {
            "time": 20,
            "experiment_definition": {
                "data": {
                    "time_per_pdf": 15,
                    "list_of_temperatures": [100, 200, 300],
                    "ramp_rate": 0,
                    "settle_time": 10,
                    "q_max": 35,
                }
            },
            "sample_info": {"data": {"capillary": "fq1.0"}},
            "data_session_directory": "/path/to/data/2026/cm12345-1",
            "scan_file": "i15-1-10004",
            "scan_type": "Empty Capillary",
            "auxiliary_scans": {
                AuxiliaryScanType.AIR.value: {
                    "instrument_session": "cm12345-1",
                    "pin": None,
                    "time_per_pdf": 25.0,
                    "list_of_temperatures": None,
                    "tiled_id": "tiled_id_1",
                    "filename": "i15-1-10000.nxs",
                    "instrument_session_directory": "/path/to/data/2026/cm12345-1",
                    "filepath": "/path/to/data/2026/cm12345-1/i15-1-10000.nxs",
                }
            },
        }
    }
    return {
        "tiled_id_5": result_5,
        "tiled_id_4": result_4,
        "tiled_id_3": result_3,
        "tiled_id_2": result_2,
        "tiled_id_1": result_1,
    }


@pytest.fixture
def mock_tiled_searches(
    tiled_client: MagicMock, fake_tiled_contents: dict[str, Any]
) -> tuple[MagicMock, MagicMock, MagicMock, MagicMock, MagicMock, MagicMock]:

    sort_result = MagicMock()
    sort_result.sort = MagicMock(return_value=fake_tiled_contents)

    search_result_5 = MagicMock()
    search_result_5.search = MagicMock(return_value=sort_result)
    search_result_4 = MagicMock()
    search_result_4.search = MagicMock(return_value=search_result_5)
    search_result_3 = MagicMock()
    search_result_3.search = MagicMock(return_value=search_result_4)
    search_result_2 = MagicMock()
    search_result_2.search = MagicMock(return_value=search_result_3)

    tiled_client["i15-1/cm12345/cm12345-1"].search = MagicMock(
        return_value=search_result_2
    )

    return (
        tiled_client,
        search_result_2,
        search_result_3,
        search_result_4,
        search_result_5,
        sort_result,
    )


def test_get_suitable_tiled_background_makes_expected_searches(
    mock_tiled_searches: tuple[
        MagicMock, MagicMock, MagicMock, MagicMock, MagicMock, MagicMock
    ],
    queue_params: QueueParameters,
):
    client, search_2, search_3, search_4, search_5, sort = mock_tiled_searches
    get_suitable_tiled_scan(
        client,
        AuxiliaryScan(
            instrument_session="cm12345-1", pin=None, time_per_pdf=10, q_max=35
        ),
        queue_params.tiled_stale_time_s,
    )
    client["i15-1/cm12345/cm12345-1"].search.assert_called_once_with(  # type: ignore
        Eq("stop.exit_status", "success")
    )
    search_2.search.assert_called_once_with(
        Comparison("ge", "stop.time", 30 - queue_params.tiled_stale_time_s)
    )
    search_3.search.assert_called_once_with(
        In(key="start.scan_type", value=["Air", "Empty Capillary", "Standard Sample"])
    )
    search_4.search.assert_called_once_with(
        KeyPresent("start.experiment_definition.data.time_per_pdf")
    )
    search_5.search.assert_called_once_with(
        KeyPresent("start.experiment_definition.data.q_max")
    )
    sort.sort.assert_called_once_with(("start.time", -1))


@pytest.mark.parametrize(
    "required_auxiliary, expected_result",
    [
        (
            AuxiliaryScan(
                instrument_session="cm12345-1",
                pin=StandardsPin(capillary="fq1.0", contents=None),
                time_per_pdf=10,
                q_max=30,
            ),
            TiledAuxiliary(
                instrument_session="cm12345-1",
                tiled_id="tiled_id_4",
                pin=StandardsPin(capillary="fq1.0", contents=None),
                time_per_pdf=11,
                q_max=35,
                filename="i15-1-10001.nxs",
                instrument_session_directory=Path("/path/to/data/2026/cm12345-1"),
                filepath=Path("/path/to/data/2026/cm12345-1/i15-1-10001.nxs"),
                requires=[
                    TiledAuxiliary(
                        instrument_session="cm12345-1",
                        pin=None,
                        time_per_pdf=25.0,
                        q_max=35,
                        list_of_temperatures=None,
                        requires=[],
                        tiled_id="tiled_id_1",
                        filename="i15-1-10000.nxs",
                        filepath=Path("/path/to/data/2026/cm12345-1/i15-1-10000.nxs"),
                        instrument_session_directory=Path(
                            "/path/to/data/2026/cm12345-1"
                        ),
                    )
                ],
            ),
        ),
        (
            AuxiliaryScan(
                instrument_session="cm12345-1",
                pin=StandardsPin(capillary="fq1.0", contents=None),
                time_per_pdf=10,
                required_temperatures={150, 250},
                q_max=30,
            ),
            TiledAuxiliary(
                instrument_session="cm12345-1",
                tiled_id="tiled_id_5",
                pin=StandardsPin(capillary="fq1.0", contents=None),
                time_per_pdf=15,
                q_max=35,
                filename="i15-1-10004.nxs",
                instrument_session_directory=Path("/path/to/data/2026/cm12345-1"),
                filepath=Path("/path/to/data/2026/cm12345-1/i15-1-10004.nxs"),
                list_of_temperatures=[100, 200, 300],
                requires=[
                    TiledAuxiliary(
                        instrument_session="cm12345-1",
                        pin=None,
                        time_per_pdf=25.0,
                        q_max=35,
                        list_of_temperatures=None,
                        requires=[],
                        tiled_id="tiled_id_1",
                        filename="i15-1-10000.nxs",
                        filepath=Path("/path/to/data/2026/cm12345-1/i15-1-10000.nxs"),
                        instrument_session_directory=Path(
                            "/path/to/data/2026/cm12345-1"
                        ),
                    )
                ],
            ),
        ),
    ],
)
def test_get_background_tiled_returns_most_recent_suitable_background(
    required_auxiliary: AuxiliaryScan,
    expected_result: TiledAuxiliary,
    mock_tiled_searches: tuple[MagicMock, ...],
):
    client, *_ = mock_tiled_searches
    result = get_suitable_tiled_scan(client, required_auxiliary, 1000000)
    assert result == expected_result


def test_get_suitable_tiled_background_returns_none_if_no_matching_backgrounds_found(
    mock_tiled_searches: tuple[MagicMock, ...],
):
    client, *_, final_sort = mock_tiled_searches
    final_sort.sort.return_value = {}
    assert (
        get_suitable_tiled_scan(
            client,
            AuxiliaryScan(
                instrument_session="cm12345-1", pin=None, time_per_pdf=10, q_max=30
            ),
            1000000,
        )
        is None
    )


def test_get_suitable_tiled_background_returns_none_if_tiled_node_not_found(
    tiled_client: MagicMock, caplog: LogCaptureFixture
):
    tiled_client.__getitem__.side_effect = KeyError

    with caplog.at_level(logging.WARNING):
        result = get_suitable_tiled_scan(
            tiled_client,
            AuxiliaryScan(
                instrument_session="cm12345-1", pin=None, time_per_pdf=10, q_max=25
            ),
            1000000,
        )

    assert result is None
    assert (
        "Failed to get data from i15-1/cm12345/cm12345-1. Assuming first collection "
        "of session."
    ) in caplog.text


def test_get_suitable_tiled_background_skips_tiled_scan_if_no_capillary_found_and_warns(
    mock_tiled_searches: tuple[MagicMock, ...], caplog: LogCaptureFixture
):
    client, *_, final_sort = mock_tiled_searches
    result = MagicMock()
    result.metadata = {
        "start": {
            "time": 10,
            "experiment_definition": {"data": {"time_per_pdf": 11}},
            "sample_info": {"data": {}},
            "data_session_directory": "/path/to/data/2026/cm12345-1",
            "scan_file": "i15-1-10001",
            "scan_type": "Empty Capillary",
        }
    }
    final_sort.sort.return_value = {"tiled_id_1": result}
    with caplog.at_level(logging.WARNING):
        tiled_scan = get_suitable_tiled_scan(
            client,
            AuxiliaryScan(
                instrument_session="cm12345-1", pin=None, time_per_pdf=10, q_max=30
            ),
            1000000,
        )
    assert tiled_scan is None
    assert "No capillary found for tiled scan 'tiled_id_1'" in caplog.text


def test_get_suitable_tiled_background_skips_tiled_scan_if_scan_type_doesnt_match(
    mock_tiled_searches: tuple[MagicMock, ...], caplog: LogCaptureFixture
):
    client, *_, final_sort = mock_tiled_searches
    result = MagicMock()
    result.metadata = {
        "start": {
            "time": 10,
            "experiment_definition": {"data": {"time_per_pdf": 11, "q_max": 25}},
            "sample_info": {"data": {"capillary": "fq1.0"}},
            "data_session_directory": "/path/to/data/2026/cm12345-1",
            "scan_file": "i15-1-10001",
            "scan_type": "Air",  # Can't be an air scan as a capillary is given
        }
    }
    final_sort.sort.return_value = {"tiled_id_1": result}
    with caplog.at_level(logging.WARNING):
        tiled_scan = get_suitable_tiled_scan(
            client,
            AuxiliaryScan(
                instrument_session="cm12345-1", pin=None, time_per_pdf=10, q_max=30
            ),
            1000000,
        )
    assert tiled_scan is None
    assert (
        "Inferred auxiliary type: 'Empty Capillary' does not match scan type in "
        + "metadata: 'Air' for auxiliary scan 'tiled_id_1'."
        in caplog.text
    )


def test_construct_tiled_auxiliary_skips_missing_required_auxiliaries_and_warns(
    fake_tiled_contents: dict[str, Any], caplog: LogCaptureFixture
):
    # This tiled scan is older than tiled_stale_time
    del fake_tiled_contents["tiled_id_1"]

    result = construct_tiled_auxiliary(fake_tiled_contents, "tiled_id_2", "cm12345-1")

    with caplog.at_level(logging.WARNING):
        assert result == TiledAuxiliary(
            # Required scan can't be found
            requires=[],
            instrument_session="cm12345-1",
            pin=StandardsPin(capillary="fq1.0", contents=None),
            time_per_pdf=9.0,
            q_max=30,
            list_of_temperatures=None,
            tiled_id="tiled_id_2",
            filename="i15-1-10002.nxs",
            filepath=Path("/path/to/data/2026/cm12345-1/i15-1-10002.nxs"),
            instrument_session_directory=Path("/path/to/data/2026/cm12345-1"),
        )

    assert "Could not find tiled auxiliary tiled_id_1 in container" in caplog.text
    assert "tiled_id_2 may be considered unsuitable" in caplog.text
