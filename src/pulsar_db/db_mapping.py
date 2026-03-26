from __future__ import annotations

import hashlib
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Any

import numpy as np

from pulsar_db.profiles_parser import ParsedProfilesFile


def file_sha256(path: str | Path, chunk_size: int = 1024 * 1024) -> str:
    file_path = Path(path).expanduser().resolve()
    hasher = hashlib.sha256()

    with file_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(chunk_size), b""):
            hasher.update(chunk)

    return hasher.hexdigest()


def _to_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(str(value).replace(",", "."))
    except Exception:
        return None


def _to_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    try:
        return int(float(str(value).replace(",", ".")))
    except Exception:
        return None


def _to_bool_sumchan(value: Any) -> bool | None:
    if value in (None, ""):
        return None

    s = str(value).strip().lower()
    if s in {"yes", "y", "true", "1"}:
        return True
    if s in {"no", "n", "false", "0"}:
        return False
    return None


def _parse_header_date(value: Any) -> date | None:
    if value in (None, ""):
        return None

    s = str(value).strip()
    parts = s.split(".")
    if len(parts) != 3:
        return None

    try:
        dd = int(parts[0])
        mm = int(parts[1])
        yyyy = int(parts[2])
        return date(yyyy, mm, dd)
    except ValueError:
        return None


def _parse_header_time_and_extra(value: Any) -> tuple[time | None, int | None]:
    """
    Supports both:
      - "21:08:55 8536729"
      - "21:08:55.8536729"
    """
    if value in (None, ""):
        return None, None

    s = str(value).strip()
    hhmmss = s
    extra = None

    if " " in s:
        parts = " ".join(s.split()).split(" ")
        hhmmss = parts[0]
        if len(parts) > 1:
            try:
                extra = int(parts[1])
            except ValueError:
                extra = None
    elif s.count(":") == 2 and "." in s:
        left, right = s.rsplit(".", 1)
        hhmmss = left
        if right.isdigit():
            extra = int(right)

    hms = hhmmss.split(":")
    if len(hms) != 3:
        return None, extra

    try:
        hh = int(hms[0])
        mm = int(hms[1])
        ss = int(hms[2])
        return time(hh, mm, ss), extra
    except ValueError:
        return None, extra


def build_raw_file_row(parsed: ParsedProfilesFile, checksum: str | None = None) -> dict[str, Any]:
    file_path = parsed.file_path
    stat = file_path.stat()

    return {
        "filepath": str(file_path),
        "checksum": checksum or file_sha256(file_path),
        "size_bytes": int(stat.st_size),
        "mtime": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc),
    }


def build_container_row(
    pulsar_id: int,
    filepath: str | Path,
    *,
    kind: str = "raw",
    version: str = "v1",
    checksum: str | None = None,
    notes: str | None = None,
) -> dict[str, Any]:
    container_path = Path(filepath).expanduser().resolve()

    return {
        "pulsar_id": int(pulsar_id),
        "kind": kind,
        "version": version,
        "filepath": str(container_path),
        "checksum": checksum,
        "notes": notes,
    }


def build_container_dataset_row(
    container_id: int,
    dataset_key: str,
    role: str,
    *,
    array: np.ndarray | None = None,
    dtype: str | None = None,
    shape: list[int] | None = None,
) -> dict[str, Any]:
    inferred_dtype = dtype
    inferred_shape = shape

    if array is not None:
        arr = np.asarray(array)
        if inferred_dtype is None:
            inferred_dtype = str(arr.dtype)
        if inferred_shape is None:
            inferred_shape = [int(x) for x in arr.shape]

    return {
        "container_id": int(container_id),
        "dataset_key": str(dataset_key),
        "role": str(role),
        "dtype": inferred_dtype,
        "shape": inferred_shape,
    }


def make_dataset_key(observation_id: int, role: str) -> str:
    if role == "pulses":
        return f"/sessions/{observation_id}/pulses"
    if role == "avg_profile":
        return f"/sessions/{observation_id}/avg_profile"
    if role == "pulsar_template":
        return "/pulsar_avg_profile"
    raise ValueError(f"Unsupported dataset role: {role}")


def build_observation_row(
    parsed: ParsedProfilesFile,
    pulsar_id: int,
    raw_file_id: int,
    *,
    pulses_dataset_id: int | None = None,
    avgprof_dataset_id: int | None = None,
) -> dict[str, Any]:
    header = parsed.header

    obs_date = _parse_header_date(header.get("date"))
    obs_time, time_extra_raw = _parse_header_time_and_extra(header.get("time"))

    period_s = _to_float(header.get("period"))
    tay_ms = _to_float(header.get("tay"))
    n_pulses = _to_int(header.get("numpuls"))
    n_points_win = _to_int(header.get("numpointwin"))
    dm = _to_float(header.get("dm"))
    f0 = _to_float(header.get("F0"))
    f_comp = _to_float(header.get("Fcomp"))
    f_511 = _to_float(header.get("F511"))
    win_first_point = _to_int(header.get("f_point_win"))
    win_last_point = _to_int(header.get("l_point_win"))
    sumchan = _to_bool_sumchan(header.get("sumchan"))

    if n_pulses is None:
        n_pulses = parsed.num_pulses

    if n_points_win is None:
        n_points_win = parsed.samples_per_pulse

    return {
        "pulsar_id": int(pulsar_id),
        "raw_file_id": int(raw_file_id),
        "pulses_dataset_id": None if pulses_dataset_id is None else int(pulses_dataset_id),
        "avgprof_dataset_id": None if avgprof_dataset_id is None else int(avgprof_dataset_id),
        "obs_date": obs_date,
        "obs_time": obs_time,
        "time_extra_raw": time_extra_raw,
        "period_s": period_s,
        "tay_ms": tay_ms,
        "n_pulses": n_pulses,
        "n_points_win": n_points_win,
        "dm": dm,
        "f0": f0,
        "f_comp": f_comp,
        "f_511": f_511,
        "win_first_point": win_first_point,
        "win_last_point": win_last_point,
        "sumchan": sumchan,
        "header_raw": header,
    }


def build_avg_profile(parsed: ParsedProfilesFile) -> np.ndarray:
    data = np.asarray(parsed.raw_data_pulses, dtype=float)
    if data.ndim != 2:
        raise ValueError(f"Expected 2D pulse matrix, got shape={data.shape}")

    background = np.median(data, axis=1)
    avg_profile = (data - background[:, None]).mean(axis=0)
    return np.asarray(avg_profile, dtype=float)