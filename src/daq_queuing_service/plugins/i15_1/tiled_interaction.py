import time
from pathlib import Path
from typing import Any

from cachetools import TTLCache, cached
from daq_config_server.models.i15_1.standards_puck import StandardsPin
from tiled.client.container import Container
from tiled.queries import Comparison, Eq, In, KeyPresent

from daq_queuing_service.log import LOGGER
from daq_queuing_service.plugins.i15_1.auxiliary import (
    AuxiliaryScan,
    AuxiliaryScanType,
    TiledAuxiliary,
)

# Ignoring the following rules as the tiled client is poorly typed and scares the linter
# pyright: reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false
# pyright: reportUnknownArgumentType=false
# pyright: reportUnknownLambdaType=false

cache = TTLCache(maxsize=100, ttl=1)


def get_suitable_tiled_scan(
    tiled_client: Container, required_scan: AuxiliaryScan, stale_time_s: int
) -> TiledAuxiliary | None:

    @cached(cache)
    def _query_tiled(
        instrument_session: str, stale_time_s: int
    ) -> list[TiledAuxiliary]:
        tiled_node = f"i15-1/{instrument_session.split('-')[0]}/{instrument_session}"
        oldest_valid_time = time.time() - stale_time_s
        t1 = time.monotonic()

        try:
            result = dict[str, Any](
                (
                    tiled_client[tiled_node]
                    .search(Eq("stop.exit_status", "success"))
                    .search(Comparison("ge", "stop.time", oldest_valid_time))
                    .search(In("start.scan_type", list(AuxiliaryScanType)))
                    .search(KeyPresent("start.experiment_definition.data.time_per_pdf"))
                    .search(KeyPresent("start.experiment_definition.data.q_max"))
                    .sort(("start.time", -1))
                ).items()
            )

        except KeyError:
            LOGGER.warning(
                f"Failed to get data from {tiled_node}. Assuming first "
                "collection of session."
            )
            return []

        LOGGER.info(f"Tiled query executed in {time.monotonic() - t1}s")

        auxiliary_scans: list[TiledAuxiliary] = []

        for tiled_id in result:
            if auxiliary_scan := construct_tiled_auxiliary(
                result, tiled_id, instrument_session
            ):
                auxiliary_scans.append(auxiliary_scan)

        LOGGER.info(
            f"Found {len(auxiliary_scans)} auxiliary scans in tiled since "
            + f"{stale_time_s}s ago for visit {instrument_session}."
        )
        LOGGER.info(
            "Tiled auxiliary scans retrieved and constructed in "
            + f"{time.monotonic() - t1}s"
        )
        return auxiliary_scans

    auxiliary_scans = _query_tiled(required_scan.instrument_session, stale_time_s)
    for scan in auxiliary_scans:
        if scan.is_suitable(required_scan):
            LOGGER.info(f"Found suitable auxiliary scan in tiled: {scan.tiled_id}")
            return scan
    LOGGER.info(
        f"Found no suitable auxiliary scans in tiled matching: {required_scan}."
    )


def construct_tiled_auxiliary(
    container: dict[str, Any], tiled_id: str, instrument_session: str
) -> TiledAuxiliary | None:
    if tiled_id not in container:
        LOGGER.warning(
            f"Could not find tiled auxiliary {tiled_id} in container. "
            + "It may be older than tiled_stale_time"
        )
        return
    start_doc = container[tiled_id].metadata["start"]
    filename = f"{start_doc['scan_file']}.nxs"
    instrument_session_directory = Path(start_doc["data_session_directory"])
    filepath = instrument_session_directory / filename

    sample = start_doc.get("sample_info")

    if sample is None:
        pin = None
    else:
        capillary = sample["data"].get("capillary")
        if not capillary:
            LOGGER.warning(f"No capillary found for tiled scan '{tiled_id}'. Skipping.")
            return
        pin = StandardsPin(
            capillary=sample["data"]["capillary"],
            contents=sample["data"].get("composition"),
        )
    time_per_pdf = start_doc["experiment_definition"]["data"]["time_per_pdf"]
    q_max = start_doc["experiment_definition"]["data"]["q_max"]
    list_of_temperatures = start_doc["experiment_definition"]["data"].get(
        "list_of_temperatures"
    )
    requires = []
    for required_aux in start_doc.get("auxiliary_scans", {}).values():
        if auxiliary := construct_tiled_auxiliary(
            container, required_aux["tiled_id"], instrument_session
        ):
            requires.append(auxiliary)
        else:
            LOGGER.warning(
                f"{tiled_id} may be considered unsuitable as some of its requirements "
                + "cannot be found."
            )

    auxiliary_scan = TiledAuxiliary(
        tiled_id=tiled_id,
        instrument_session=instrument_session,
        filename=filename,
        instrument_session_directory=instrument_session_directory,
        filepath=filepath,
        pin=pin,
        time_per_pdf=time_per_pdf,
        q_max=q_max,
        list_of_temperatures=list_of_temperatures,
        requires=[scan for scan in requires if scan is not None],
    )
    if auxiliary_scan.kind != start_doc["scan_type"]:
        LOGGER.warning(
            f"Inferred auxiliary type: '{auxiliary_scan.kind}' does not match "
            + f"scan type in metadata: '{start_doc['scan_type']}' for auxiliary"
            + f" scan '{tiled_id}'. Skipping."
        )
        return
    return auxiliary_scan
