from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np


def _strip_comment(line: str) -> str:
    return line.split("#", 1)[0].strip()


def _to_float(value: str | None) -> float | None:
    if value is None:
        return None

    s = str(value).strip()
    if not s:
        return None

    try:
        return float(s.replace(",", "."))
    except ValueError:
        return None


def _to_int(value: str | None) -> int | None:
    if value is None:
        return None

    s = str(value).strip()
    if not s:
        return None

    try:
        return int(float(s.replace(",", ".")))
    except ValueError:
        return None


@dataclass(slots=True)
class ParsedTemplateFile:
    file_path: Path
    file_name: str
    source_name: str | None
    n_input_pulses: int | None
    tay_ms: float | None
    header: dict[str, Any]
    flux_profile: np.ndarray

    @property
    def n_bins(self) -> int:
        return int(self.flux_profile.shape[0])

    def raw_metadata(self) -> dict[str, Any]:
        return {
            "file_name": self.file_name,
            "file_path": str(self.file_path),
            "source_name": self.source_name,
            "n_input_pulses": self.n_input_pulses,
            "tay_ms": self.tay_ms,
            "n_bins": self.n_bins,
            "header": self.header,
            "data_kind": "template_avg_profile",
        }


def _guess_source_name(header: dict[str, Any], file_path: Path) -> str | None:
    for key in ("name", "psrname", "pulsar", "source", "psr"):
        value = header.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()

    stem = file_path.stem
    if "_" in stem:
        return stem.split("_", 1)[0].strip()

    return stem.strip() or None


def read_template_csv(path: str | Path) -> tuple[dict[str, Any], np.ndarray]:
    file_path = Path(path).expanduser().resolve()

    header: dict[str, Any] = {}
    flux_values: list[float] = []

    in_flux_section = False

    with file_path.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            line = _strip_comment(raw_line)

            if not line:
                continue

            if not in_flux_section:
                if line.lower() == "flux":
                    in_flux_section = True
                    continue

                parts = line.split(maxsplit=1)
                key = parts[0]
                value = parts[1] if len(parts) > 1 else None
                header[key] = value
                continue

            value = _to_float(line)
            if value is None:
                raise ValueError(
                    f"Failed to parse flux value in template file {file_path}: {raw_line!r}"
                )
            flux_values.append(value)

    if not in_flux_section:
        raise ValueError(f"Template file does not contain 'flux' section: {file_path}")

    if not flux_values:
        raise ValueError(f"Template file contains no flux values: {file_path}")

    return header, np.asarray(flux_values, dtype=float)


def load_template_csv(path: str | Path) -> ParsedTemplateFile:
    file_path = Path(path).expanduser().resolve()
    header, flux_profile = read_template_csv(file_path)

    source_name = _guess_source_name(header, file_path)
    n_input_pulses = _to_int(header.get("numpuls"))
    tay_ms = _to_float(header.get("tay"))

    return ParsedTemplateFile(
        file_path=file_path,
        file_name=file_path.name,
        source_name=source_name,
        n_input_pulses=n_input_pulses,
        tay_ms=tay_ms,
        header=header,
        flux_profile=flux_profile,
    )