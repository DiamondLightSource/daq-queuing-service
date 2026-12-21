from typing import Literal

import pytest
from daq_config_server.models.i15_1.standards_puck import (
    STANDARD_CAPILLARY,
    STANDARD_SAMPLE,
    StandardsPin,
)

from daq_queuing_service.plugins.i15_1.auxiliary import (
    AuxiliaryScan,
    combine_auxiliary_requirements,
)


def air(
    time_per_pdf: float,
    q_max: Literal[25, 30, 35, 40],
    instrument_session: str = "cm12345-1",
) -> AuxiliaryScan:
    return AuxiliaryScan(
        pin=None,
        time_per_pdf=time_per_pdf,
        q_max=q_max,
        instrument_session=instrument_session,
    )


def empty_capillary(
    time_per_pdf: float,
    q_max: Literal[25, 30, 35, 40],
    capillary: STANDARD_CAPILLARY,
    required_temperatures: set[int] | None = None,
    instrument_session: str = "cm12345-1",
):
    return AuxiliaryScan(
        pin=StandardsPin(capillary=capillary, contents=None),
        time_per_pdf=time_per_pdf,
        q_max=q_max,
        required_temperatures=required_temperatures,
        instrument_session=instrument_session,
    )


def standard_sample(
    time_per_pdf: float,
    q_max: Literal[25, 30, 35, 40],
    capillary: STANDARD_CAPILLARY,
    contents: STANDARD_SAMPLE,
    instrument_session: str = "cm12345-1",
):
    return AuxiliaryScan(
        pin=StandardsPin(capillary=capillary, contents=contents),
        time_per_pdf=time_per_pdf,
        q_max=q_max,
        instrument_session=instrument_session,
    )


@pytest.mark.parametrize(
    "auxiliary, required, expected_is_suitable",
    [
        (
            standard_sample(50, 30, "bs1.0", "Silicon"),
            standard_sample(50, 30, "bs1.0", "Silicon"),
            True,
        ),
        (
            standard_sample(50, 30, "bs1.0", "Silicon"),
            standard_sample(50, 35, "bs1.0", "Silicon"),
            False,
        ),
        (
            standard_sample(50, 30, "bs1.0", "Silicon"),
            standard_sample(50, 30, "bs1.0", "Silicon", instrument_session="cm12345-2"),
            False,
        ),
        (
            standard_sample(50, 30, "bs1.0", "Silicon"),
            standard_sample(50, 30, "bs1.5", "Silicon"),
            False,
        ),
        (
            empty_capillary(50, 30, "bs1.0", {100, 200, 300}),
            empty_capillary(50, 30, "bs1.0"),
            False,
        ),
        (
            empty_capillary(50, 30, "bs1.0", {100, 200, 300}),
            empty_capillary(50, 30, "bs1.0", {100, 200, 300, 400}),
            False,
        ),
        (
            empty_capillary(50, 30, "bs1.0", {100, 200, 300, 400}),
            empty_capillary(50, 30, "bs1.0", {100, 200, 300}),
            True,
        ),
        (
            empty_capillary(50, 40, "bs1.0", {90, 95, 250, 300, 450, 490}),
            empty_capillary(50, 25, "bs1.0", {95, 250, 300, 450}),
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
            empty_capillary(10, 30, "bs1.0", {150, 250, 350}),
            empty_capillary(50, 25, "bs1.0", {100, 200, 300}),
            # Max time_per_pdf, max q_max, all temperatures
            empty_capillary(50, 30, "bs1.0", {100, 150, 200, 250, 300, 350}),
        ),
        (
            standard_sample(100, 40, "bs1.0", "Silicon"),
            standard_sample(50, 30, "bs1.0", "Silicon"),
            standard_sample(100, 40, "bs1.0", "Silicon"),
        ),
        (
            empty_capillary(40, 30, "bs1.0", {50, 610}),
            empty_capillary(100, 30, "bs1.0", {100, 200, 300}),
            empty_capillary(100, 30, "bs1.0", {50, 100, 200, 300, 610}),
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
            standard_sample(50, 30, "bs1.0", "Silicon"),
            standard_sample(50, 30, "bs1.0", "Ga/In"),
        ),
        (
            empty_capillary(50, 30, "fq1.5", {100, 200}),
            empty_capillary(50, 30, "fq1.5", set()),
        ),
        (
            standard_sample(50, 30, "bs1.0", "Silicon"),
            standard_sample(50, 30, "bs1.0", "Silicon", instrument_session="cm12345-2"),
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
                air(20.0, 35),
                empty_capillary(20.0, 25, "fq1.0"),
            ],
            [
                air(20.0, 30),
                empty_capillary(20.0, 40, "fq1.0"),
            ],
            [
                air(20.0, 35),
                empty_capillary(20.0, 40, "fq1.0"),
            ],
        ),
        (
            [
                air(20.0, 40),
                empty_capillary(20.0, 35, "fq1.0", {100, 150}),
            ],
            [
                air(20.0, 30),
                empty_capillary(20.0, 25, "fq1.0"),
            ],
            [
                air(20.0, 40),
                empty_capillary(20.0, 35, "fq1.0", {100, 150}),
                empty_capillary(20.0, 25, "fq1.0"),
            ],
        ),
        (
            [
                air(20, 35),
                empty_capillary(20.0, 35, "fq1.0", {100, 200}),
            ],
            [
                air(20, 35),
                empty_capillary(20.0, 35, "fq1.0", {400, 500}),
            ],
            [
                air(20, 35),
                empty_capillary(20.0, 35, "fq1.0", {100, 200, 400, 500}),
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
