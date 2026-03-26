from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np


def read_profiles(filename: str | Path) -> tuple[dict[str, Any], np.ndarray]:
    """
    Read PulseViewer *_profiles.txt and return:
      - parsed header
      - original individual pulses without baseline subtraction

    The expected header format is like:

        numpar      15
        name        0301+19
        date        26.12.2020
        time        21:08:55  8536729
        period      1,38768649651
        numpuls     146
        tay         1,2288
        numpointwin 570
        sumchan     no
        dm          15,69
        F0          109584
        Fcomp       111878,921875
        F511        112079,1171875
        f_point_win 0
        l_point_win 569
    """
    file_path = Path(filename).expanduser().resolve()

    with file_path.open("r", encoding="utf-8") as file:
        first_line_numpar, first_line_value = file.readline().split()
        header: dict[str, Any] = {first_line_numpar: first_line_value}

        for _ in range(int(first_line_value) - 1):
            key, *values = file.readline().split()

            if key == "time" and len(values) >= 2:
                # Store as "HH:MM:SS.extra"
                header[key] = f"{values[0]}.{values[1]}"
            elif values:
                header[key] = values[0].replace(",", ".")
            else:
                header[key] = None

        num_pulses = int(header["numpuls"])
        n_points = int(header["l_point_win"]) + 1

        data_pulses: list[list[float]] = []
        for _ in range(num_pulses):
            file.readline()  # pulse separator / label line
            pulse_values: list[float] = []

            for _ in range(n_points):
                _, value = file.readline().split()
                pulse_values.append(float(value.replace(",", ".")))

            data_pulses.append(pulse_values)

    return header, np.asarray(data_pulses, dtype=float)


def estimate_background_and_main_pulse(
    data_pulses: np.ndarray,
) -> tuple[np.ndarray, list[float]]:
    """
    Compute per-pulse median background and average baseline-subtracted profile
    on demand, without storing the processed pulse matrix.
    """
    data = np.asarray(data_pulses, dtype=float)
    if data.ndim != 2:
        raise ValueError(f"data_pulses must be 2D, got shape={data.shape}")

    background_arr = np.median(data, axis=1)
    main_pulse = (data - background_arr[:, None]).mean(axis=0)
    background = [float(x) for x in background_arr]
    return main_pulse, background


@dataclass(slots=True)
class ParsedProfilesFile:
    file_path: Path
    file_name: str
    source_name: str | None
    header: dict[str, Any]
    raw_data_pulses: np.ndarray

    @property
    def num_pulses(self) -> int:
        return int(self.raw_data_pulses.shape[0])

    @property
    def samples_per_pulse(self) -> int:
        return int(self.raw_data_pulses.shape[1])

    def estimate_background(self) -> list[float]:
        _, background = estimate_background_and_main_pulse(self.raw_data_pulses)
        return background

    def estimate_main_pulse(self) -> np.ndarray:
        main_pulse, _ = estimate_background_and_main_pulse(self.raw_data_pulses)
        return main_pulse

    def raw_metadata(self) -> dict[str, Any]:
        return {
            "file_name": self.file_name,
            "file_path": str(self.file_path),
            "source_name": self.source_name,
            "header": self.header,
            "num_pulses": self.num_pulses,
            "samples_per_pulse": self.samples_per_pulse,
            "data_kind": "raw_individual_pulses",
            "baseline_subtracted": False,
        }


def _guess_source_name(header: dict[str, Any], file_path: Path) -> str | None:
    for key in ("name", "psrname", "pulsar", "source", "psr"):
        value = header.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()

    stem = file_path.stem
    if stem.endswith("_profiles"):
        return stem[: -len("_profiles")]
    return stem or None


def load_profiles_txt(path: str | Path) -> ParsedProfilesFile:
    file_path = Path(path).expanduser().resolve()
    header, raw_data_pulses = read_profiles(file_path)
    source_name = _guess_source_name(header, file_path)

    return ParsedProfilesFile(
        file_path=file_path,
        file_name=file_path.name,
        source_name=source_name,
        header=header,
        raw_data_pulses=raw_data_pulses,
    )