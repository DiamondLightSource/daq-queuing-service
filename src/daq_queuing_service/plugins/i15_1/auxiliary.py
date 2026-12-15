from abc import abstractmethod
from collections.abc import Iterable, Sequence
from enum import StrEnum
from pathlib import Path
from typing import Literal, NoReturn, Self

from daq_config_server.models.i15_1.standards_puck import StandardsPin
from pydantic import BaseModel, ConfigDict, Field, computed_field

from daq_queuing_service.task_queue.task import Experiment, Task, TaskWithPosition

MAX_TEMPERATURE_GAP = 100

# Should merge with equivalent in crystallography-bluesky once
# https://github.com/DiamondLightSource/daq-queuing-service/issues/131 is done
Q_MAX_OPTIONS = Literal[25, 30, 35, 40]


class AuxiliaryScanType(StrEnum):
    AIR = "Air"
    EMPTY_CAPILLARY = "Empty Capillary"
    STANDARD_SAMPLE = "Standard Sample"


def is_auxiliary_experiment(experiment: Experiment) -> bool:
    return experiment.experiment_definition.name in list(AuxiliaryScanType)


def _temperature_close_enough(temp1: int, temp2: int) -> bool:
    return abs(temp1 - temp2) <= MAX_TEMPERATURE_GAP


def _temperature_covered(
    required_temperature: int, list_of_temperatures: list[int]
) -> bool:
    return any(
        _temperature_close_enough(temp, required_temperature)
        for temp in list_of_temperatures
    )


def _get_best_fit_temperature(
    required_temperature: int, sorted_temperatures: list[int]
) -> int:
    # Find the highest temperature in sorted_temperatures that could share with
    # the required temperature, and return the average.
    highest_temp_that_could_share = next(
        temp
        for temp in sorted_temperatures[::-1]
        if _temperature_close_enough(temp, required_temperature + MAX_TEMPERATURE_GAP)
    )
    return (highest_temp_that_could_share + required_temperature) // 2


def get_efficient_temperatures(list_of_temperatures: Iterable[int]) -> list[int]:
    sorted_temperatures = sorted(list_of_temperatures)
    temperatures: list[int] = []

    for temp in sorted_temperatures:
        if _temperature_covered(temp, temperatures):
            continue

        temperatures.append(_get_best_fit_temperature(temp, sorted_temperatures))

    return temperatures


def combine_auxiliary_requirements(
    required_auxiliaries_1: Sequence["AuxiliaryScan"],
    required_auxiliaries_2: list["AuxiliaryScan"],
) -> list["AuxiliaryScan"]:
    result: list[AuxiliaryScan] = []
    remaining = required_auxiliaries_2.copy()
    for aux1 in required_auxiliaries_1:
        for aux2 in remaining:
            if combined := aux1.attempt_to_combine_with(aux2):
                result.append(combined)
                remaining.remove(aux2)

                break
        else:
            result.append(aux1)

    return result + remaining


class BaseAuxiliaryScan(BaseModel):
    model_config = ConfigDict(frozen=True)
    instrument_session: str
    pin: StandardsPin | None
    time_per_pdf: float
    q_max: Q_MAX_OPTIONS

    # This will break the nexus writer because it's a list
    requires: list[Self] = Field(default_factory=lambda: [])

    @computed_field
    @property
    def kind(self) -> AuxiliaryScanType:
        if self.pin is None:
            return AuxiliaryScanType.AIR
        if self.pin.contents is None:
            return AuxiliaryScanType.EMPTY_CAPILLARY
        return AuxiliaryScanType.STANDARD_SAMPLE

    def is_suitable(
        self,
        required_background: "AuxiliaryScan",
    ) -> bool:
        """Determine if this background is suitable compared to an experiment's required
        background. This includes checking that scans in required_background.requires
        have a suitable pairing in self.requires, to ensure nested requirements are
        taken into account.

        Args:
            required_background (AuxiliaryScan): The required background

        Returns:
            bool: True if suitable, False if not
        """
        if not self._temperatures_match(required_background.required_temperatures):
            return False

        for required in required_background.requires:
            if not any(r.is_suitable(required) for r in self.requires):
                return False

        return (
            self.instrument_session == required_background.instrument_session
            and self.pin == required_background.pin
            and self.time_per_pdf >= required_background.time_per_pdf
            and self.q_max >= required_background.q_max
        )

    @abstractmethod
    def _temperatures_match(self, required_temperatures: set[int] | None) -> bool: ...


class AuxiliaryScan(BaseAuxiliaryScan):
    """Auxiliary scans are scans added automatically by the queue, such as background
    scans and standard sample calibration scans. They are needed for analysis of user
    sample data collections.
    """

    required_temperatures: set[int] | None = None

    @computed_field
    @property
    def temperatures_to_run(self) -> list[int] | None:
        if not self.required_temperatures:
            return

        return get_efficient_temperatures(self.required_temperatures)

    @property
    def is_room_temperature(self):
        return not bool(self.required_temperatures)

    def attempt_to_combine_with(
        self, required_background: "AuxiliaryScan"
    ) -> "AuxiliaryScan | None":
        """Creates a background that combines the requirements of this background object
        and a provided required background, if possible. Anything that previously deemed
        this scan as suitable should also deem the combined scan suitable.

        Args:
            required_background (AuxiliaryScan): The required background

        Returns:
            AuxiliaryScan | None: The combined background, or None if one is not
            possible.
        """
        if not self.instrument_session == required_background.instrument_session:
            return
        if not self.pin == required_background.pin:
            return

        if self.is_room_temperature is not required_background.is_room_temperature:
            # Backgrounds cannot be matched if one is room temp and one is not
            return

        if required_background.required_temperatures and self.required_temperatures:
            temperatures = (
                required_background.required_temperatures | self.required_temperatures
            )

        else:
            temperatures = None

        result = AuxiliaryScan(
            instrument_session=self.instrument_session,
            pin=self.pin,
            time_per_pdf=max(self.time_per_pdf, required_background.time_per_pdf),
            required_temperatures=temperatures,
            q_max=max(self.q_max, required_background.q_max),
            requires=combine_auxiliary_requirements(
                self.requires, required_background.requires
            ),
        )
        assert result.is_suitable(required_background)
        return result

    def _temperatures_match(self, required_temperatures: set[int] | None) -> bool:
        if self.required_temperatures and required_temperatures:
            # All required temperatures should be represented
            return required_temperatures <= self.required_temperatures

        return not self.required_temperatures and not required_temperatures


class FrozenAuxiliary(BaseAuxiliaryScan):
    list_of_temperatures: list[int] | None = None

    def _temperatures_match(self, required_temperatures: set[int] | None) -> bool:
        if self.list_of_temperatures and required_temperatures:
            return all(
                _temperature_covered(temp, self.list_of_temperatures)
                for temp in required_temperatures
            )

        return not self.list_of_temperatures and not required_temperatures

    @classmethod
    def from_task(cls, task: Task | TaskWithPosition) -> Self:
        experiment = task.experiment
        assert isinstance(experiment, Experiment)

        assert is_auxiliary_experiment(experiment), (
            f"This experiment is not a background scan: {experiment}"
        )

        if experiment.sample is None:
            pin = None
        else:
            pin = StandardsPin(
                capillary=experiment.sample.data["capillary"],
                contents=experiment.sample.data["composition"],
            )

        list_of_temperatures: list[int] | None = (
            experiment.experiment_definition.data.get("list_of_temperatures")
        )
        data_collection_plan = next(
            iter(
                [
                    call.task_request
                    for call in task.blueapi_calls
                    if call.task_request.name == "data_collection"
                ]
            )
        )
        auxiliary_scans: dict[AuxiliaryScanType, TiledAuxiliary] = (
            data_collection_plan.params["metadata"].get("auxiliary_scans", {})
        )

        return cls(
            instrument_session=experiment.instrument_session,
            pin=pin,
            time_per_pdf=experiment.experiment_definition.data["time_per_pdf"],
            q_max=experiment.experiment_definition.data["q_max"],
            requires=[
                FrozenAuxiliary.model_validate(aux) for aux in auxiliary_scans.values()
            ],
            list_of_temperatures=list_of_temperatures if list_of_temperatures else None,
        )


class TiledAuxiliary(FrozenAuxiliary):
    tiled_id: str
    filename: str
    filepath: Path
    instrument_session_directory: Path

    @classmethod
    def from_experiment(cls, experiment: Experiment) -> NoReturn:
        raise NotImplementedError(
            "It does not make sense to instantiate a TiledAuxiliary from an experiment"
            + " object. It should be instantiated from tiled data"
        )
