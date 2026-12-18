import pytest
from daq_config_server.models.i15_1.standards_puck import StandardsPin

from daq_queuing_service.plugins.i15_1.auxiliary import (
    AuxiliaryScan,
    combine_auxiliary_requirements,
)


@pytest.mark.parametrize(
    "auxiliary, required, expected_is_suitable",
    [
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures=set(),
            ),
            True,
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=35,
                required_temperatures=set(),
            ),
            False,
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            AuxiliaryScan(
                instrument_session="def",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            False,
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.5", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            False,
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures={100, 200, 300},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            False,
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures={100, 200, 300},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures={100, 200, 300, 400},
            ),
            False,
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures={100, 200, 300, 400},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures={100, 200, 300},
            ),
            True,
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=40,
                required_temperatures={90, 95, 250, 300, 450, 490},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=25,
                required_temperatures={95, 250, 300, 450},
            ),
            True,
        ),
    ],
)
def test_is_suitable_works_as_expected(
    auxiliary: AuxiliaryScan, required: AuxiliaryScan, expected_is_suitable: bool
):
    assert auxiliary.is_suitable(required) is expected_is_suitable


@pytest.mark.parametrize(
    "auxiliary, required, expected_result",
    [
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=10,
                q_max=30,
                required_temperatures={150, 250, 350},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=25,
                required_temperatures={100, 200, 300},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,  # Max time_per_pdf
                q_max=30,  # Max q_max
                required_temperatures={100, 150, 200, 250, 300, 350},
            ),
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=100,
                q_max=40,
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=100,
                q_max=40,
            ),
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=40,
                q_max=30,
                required_temperatures={50, 610},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=100,
                q_max=30,
                required_temperatures={100, 200, 300},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=100,
                q_max=30,
                required_temperatures={50, 100, 200, 300, 610},
            ),
        ),
    ],
)
def test_attempt_to_combine_with_works_as_expected(
    auxiliary: AuxiliaryScan,
    required: AuxiliaryScan,
    expected_result: AuxiliaryScan,
):
    assert auxiliary.attempt_to_combine_with(required) == expected_result


@pytest.mark.parametrize(
    "required_temperatures, expected_temperatures_to_run",
    [
        ({100, 200, 300, 150, 250, 350}, [200, 350]),
        ({50, 100, 200, 300, 610}, [125, 300, 610]),
        ({1, 202, 203, 204, 205, 500, 700, 750}, [1, 203, 600, 750]),
        (None, None),
        (set(), None),  # type: ignore
    ],
)
def test_temperatures_to_run_computes_expected_list_of_temperatures(
    required_temperatures: set[int] | None,
    expected_temperatures_to_run: list[int] | None,
):
    auxiliary = AuxiliaryScan(
        required_temperatures=required_temperatures,
        instrument_session="",
        pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
        time_per_pdf=1,
        q_max=25,
    )

    assert auxiliary.temperatures_to_run == expected_temperatures_to_run


@pytest.mark.parametrize(
    "auxiliary, required",
    [
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=10,
                q_max=30,
                required_temperatures={150, 250, 350},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Ga/In"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures={100, 200, 300},
            ),
        ),
        (
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=10,
                q_max=30,
                required_temperatures={150, 250, 350},
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
                required_temperatures=set(),
            ),
        ),
        (
            AuxiliaryScan(
                instrument_session="def",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=10,
                q_max=30,
            ),
            AuxiliaryScan(
                instrument_session="abc",
                pin=StandardsPin(capillary="bs1.0", contents="Silicon"),
                time_per_pdf=50,
                q_max=30,
            ),
        ),
    ],
)
def test_attempt_to_combine_returns_none_when_auxiliaries_cannot_be_combined(
    auxiliary: AuxiliaryScan,
    required: AuxiliaryScan,
):
    assert auxiliary.attempt_to_combine_with(required) is None


@pytest.mark.parametrize(
    "auxiliaries_1, auxiliaries_2, expected_combined_auxiliaries",
    [
        (
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=25,
                    required_temperatures=None,
                ),
            ],
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=30,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=40,
                    required_temperatures=None,
                ),
            ],
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=40,
                    required_temperatures=None,
                ),
            ],
        ),
        (
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=40,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures={100, 150},
                ),
            ],
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=30,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=25,
                    required_temperatures=None,
                ),
            ],
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=40,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures={100, 150},
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=25,
                    required_temperatures=None,
                ),
            ],
        ),
        (
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures={100, 200},
                ),
            ],
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures={400, 500},
                ),
            ],
            [
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=None,
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures=None,
                ),
                AuxiliaryScan(
                    instrument_session="cm12345-1",
                    pin=StandardsPin(capillary="fq1.0", contents=None),
                    time_per_pdf=20.0,
                    q_max=35,
                    required_temperatures={100, 200, 400, 500},
                ),
            ],
        ),
    ],
)
def test_combine_auxiliary_requirements_combines_auxiliaries_as_expected(
    auxiliaries_1: list[AuxiliaryScan],
    auxiliaries_2: list[AuxiliaryScan],
    expected_combined_auxiliaries: list[AuxiliaryScan],
):

    assert (
        combine_auxiliary_requirements(auxiliaries_1, auxiliaries_2)
        == expected_combined_auxiliaries
    )
