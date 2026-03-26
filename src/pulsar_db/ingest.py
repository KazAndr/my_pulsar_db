from __future__ import annotations

import argparse
import json
import os
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Sequence

import h5py
import numpy as np
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool

from pulsar_db.atnf_loader import fetch_atnf_dataframe
from pulsar_db.db_mapping import (
    build_avg_profile,
    build_container_dataset_row,
    build_container_row,
    build_observation_row,
    build_raw_file_row,
    file_sha256,
    make_dataset_key,
)
from pulsar_db.profiles_parser import load_profiles_txt


CONTAINER_KIND = "raw"
CONTAINER_VERSION = "v1"
CONTAINER_SUFFIX = ".h5"

DEFAULT_TARGET_PULSARS = [
    "0301+19",
    "0809+74",
    "0950+08",
    "1112+50",
    "1133+16",
    "1237+25",
]


@dataclass(slots=True)
class IngestResult:
    profile_path: Path
    raw_data_root: Path
    source_name_raw: str
    pulsar_name: str
    raw_relative_path: str
    raw_file_id: int
    observation_id: int
    container_id: int
    pulses_dataset_id: int
    avgprof_dataset_id: int
    container_path: Path
    pulses_dataset_key: str
    avgprof_dataset_key: str


def _expand_path(path_like: str | Path) -> Path:
    return Path(os.path.expandvars(str(path_like))).expanduser().resolve()


def _get_database_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL is not set")
    return url


def _make_engine():
    return create_engine(
        _get_database_url(),
        poolclass=NullPool,
        future=True,
    )


def _get_raw_data_root(raw_data_root: str | Path | None = None) -> Path:
    if raw_data_root is not None:
        return _expand_path(raw_data_root)

    env_value = os.environ.get("RAW_DATA_ROOT")
    if not env_value:
        raise RuntimeError("RAW_DATA_ROOT is not set and was not passed explicitly")
    return _expand_path(env_value)


def _get_container_root(container_root: str | Path | None = None) -> Path:
    if container_root is not None:
        return _expand_path(container_root)

    env_value = os.environ.get("CONTAINER_ROOT")
    if not env_value:
        raise RuntimeError("CONTAINER_ROOT is not set and was not passed explicitly")
    return _expand_path(env_value)


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False)


def _normalize_pulsar_name(name: str) -> str:
    return name.strip()


def _normalize_target_pulsars(target_pulsars: Sequence[str] | None) -> list[str]:
    if target_pulsars is None:
        target_pulsars = DEFAULT_TARGET_PULSARS
    return [_normalize_pulsar_name(x) for x in target_pulsars]


def _extract_source_name_from_path(
    profile_path: Path,
    raw_data_root: Path,
    allowed_pulsars: Sequence[str] | None = None,
) -> str:
    try:
        relative = profile_path.relative_to(raw_data_root)
    except ValueError as exc:
        raise ValueError(
            f"File {profile_path} is not inside RAW_DATA_ROOT={raw_data_root}"
        ) from exc

    parts = relative.parts
    if len(parts) < 2:
        raise ValueError(
            f"Expected path like <RAW_DATA_ROOT>/<PULSAR>/..., got: {profile_path}"
        )

    source_name = _normalize_pulsar_name(parts[0])

    if allowed_pulsars is not None:
        allowed = set(_normalize_target_pulsars(allowed_pulsars))
        if source_name not in allowed:
            raise ValueError(
                f"Pulsar {source_name} is not in allowed list: {list(allowed_pulsars)}"
            )

    return source_name


def _extract_raw_relative_path(profile_path: Path, raw_data_root: Path) -> Path:
    try:
        return profile_path.relative_to(raw_data_root)
    except ValueError as exc:
        raise ValueError(
            f"File {profile_path} is not inside RAW_DATA_ROOT={raw_data_root}"
        ) from exc


def _sanitize_name_for_filename(name: str) -> str:
    return name.replace("/", "_").replace("\\", "_").strip()


def _build_pulsar_container_path(
    container_root: Path,
    pulsar_name: str,
    *,
    kind: str = CONTAINER_KIND,
    version: str = CONTAINER_VERSION,
    suffix: str = CONTAINER_SUFFIX,
) -> Path:
    safe_name = _sanitize_name_for_filename(pulsar_name)
    return (container_root / safe_name / kind / version / f"{safe_name}__{kind}__{version}{suffix}").resolve()


def _prepare_atnf_cache(
    raw_source_names: Sequence[str],
    *,
    require_atnf: bool = False,
) -> dict[str, dict[str, Any]]:
    unique_names = sorted({str(x).strip() for x in raw_source_names if str(x).strip()})
    if not unique_names:
        return {}

    try:
        df = fetch_atnf_dataframe(unique_names)
    except Exception:
        if require_atnf:
            raise
        return {}

    if df.empty:
        if require_atnf:
            raise RuntimeError(
                "ATNF query returned no matches for requested pulsars: "
                + ", ".join(unique_names)
            )
        return {}

    cache: dict[str, dict[str, Any]] = {}
    for _, row in df.iterrows():
        raw_name = row.get("RAW_NAME")
        if isinstance(raw_name, str) and raw_name.strip():
            cache[raw_name.strip()] = dict(row)

    if require_atnf:
        missing = sorted(set(unique_names) - set(cache))
        if missing:
            raise RuntimeError(
                "ATNF matches were not found for: " + ", ".join(missing)
            )

    return cache


def _build_pulsar_row_from_atnf_or_raw(
    source_name_raw: str,
    atnf_row: dict[str, Any] | None,
) -> dict[str, Any]:
    if atnf_row is None:
        return {
            "name": source_name_raw,
            "psrj": None,
            "psrb": source_name_raw if source_name_raw.startswith("B") else None,
        }

    canonical_name = atnf_row.get("NAME") or source_name_raw
    psrj = atnf_row.get("PSRJ")
    psrb = canonical_name if isinstance(canonical_name, str) and canonical_name.startswith("B") else None

    return {
        "name": canonical_name,
        "psrj": psrj,
        "psrb": psrb,
    }


def _upsert_pulsar(conn, pulsar_row: dict[str, Any]) -> tuple[int, str]:
    row = conn.execute(
        text(
            """
            INSERT INTO pulsar (
                name,
                psrj,
                psrb,
                created_at
            )
            VALUES (
                :name,
                :psrj,
                :psrb,
                NOW()
            )
            ON CONFLICT (name)
            DO UPDATE SET
                psrj = COALESCE(EXCLUDED.psrj, pulsar.psrj),
                psrb = COALESCE(EXCLUDED.psrb, pulsar.psrb)
            RETURNING pulsar_id, name
            """
        ),
        pulsar_row,
    ).one()

    return int(row.pulsar_id), str(row.name)


def _ensure_atnf_ephemeris(
    conn,
    pulsar_id: int,
    atnf_row: dict[str, Any] | None,
) -> int | None:
    if atnf_row is None:
        return None

    existing = conn.execute(
        text(
            """
            SELECT eph_id
            FROM pulsar_ephemeris
            WHERE pulsar_id = :pulsar_id
              AND source = 'ATNF'
            ORDER BY eph_id
            LIMIT 1
            """
        ),
        {"pulsar_id": pulsar_id},
    ).fetchone()

    if existing is not None:
        return int(existing.eph_id)

    row = conn.execute(
        text(
            """
            INSERT INTO pulsar_ephemeris (
                pulsar_id,
                pepoch,
                f0,
                f1,
                dm,
                raj_str,
                decj_str,
                raj_deg,
                decj_deg,
                units,
                source,
                par_raw,
                created_at
            )
            VALUES (
                :pulsar_id,
                :pepoch,
                :f0,
                :f1,
                :dm,
                :raj_str,
                :decj_str,
                :raj_deg,
                :decj_deg,
                :units,
                :source,
                :par_raw,
                NOW()
            )
            RETURNING eph_id
            """
        ),
        {
            "pulsar_id": int(pulsar_id),
            "pepoch": atnf_row.get("PEPOCH"),
            "f0": atnf_row.get("F0"),
            "f1": atnf_row.get("F1"),
            "dm": atnf_row.get("DM"),
            "raj_str": atnf_row.get("RAJ"),
            "decj_str": atnf_row.get("DECJ"),
            "raj_deg": None,
            "decj_deg": None,
            "units": None,
            "source": "ATNF",
            "par_raw": _json_dumps(
                {
                    "NAME": atnf_row.get("NAME"),
                    "PSRJ": atnf_row.get("PSRJ"),
                    "RAJ": atnf_row.get("RAJ"),
                    "DECJ": atnf_row.get("DECJ"),
                    "DM": atnf_row.get("DM"),
                    "PEPOCH": atnf_row.get("PEPOCH"),
                    "F0": atnf_row.get("F0"),
                    "F1": atnf_row.get("F1"),
                }
            ),
        },
    ).one()

    return int(row.eph_id)


def _upsert_raw_file(conn, raw_file_row: dict[str, Any]) -> int:
    row = conn.execute(
        text(
            """
            INSERT INTO raw_file (
                filepath,
                checksum,
                size_bytes,
                mtime,
                created_at
            )
            VALUES (
                :filepath,
                :checksum,
                :size_bytes,
                :mtime,
                NOW()
            )
            ON CONFLICT (filepath)
            DO UPDATE SET
                checksum = EXCLUDED.checksum,
                size_bytes = EXCLUDED.size_bytes,
                mtime = EXCLUDED.mtime
            RETURNING raw_file_id
            """
        ),
        raw_file_row,
    ).one()

    return int(row.raw_file_id)


def _upsert_observation(
    conn,
    observation_row: dict[str, Any],
) -> int:
    row = conn.execute(
        text(
            """
            INSERT INTO observation (
                pulsar_id,
                raw_file_id,
                obs_date,
                obs_time,
                time_extra_raw,
                period_s,
                tay_ms,
                n_pulses,
                n_points_win,
                dm,
                f0,
                f_comp,
                f_511,
                win_first_point,
                win_last_point,
                sumchan,
                header_raw,
                created_at
            )
            VALUES (
                :pulsar_id,
                :raw_file_id,
                :obs_date,
                :obs_time,
                :time_extra_raw,
                :period_s,
                :tay_ms,
                :n_pulses,
                :n_points_win,
                :dm,
                :f0,
                :f_comp,
                :f_511,
                :win_first_point,
                :win_last_point,
                :sumchan,
                CAST(:header_raw AS JSONB),
                NOW()
            )
            ON CONFLICT (raw_file_id)
            DO UPDATE SET
                pulsar_id = EXCLUDED.pulsar_id,
                obs_date = EXCLUDED.obs_date,
                obs_time = EXCLUDED.obs_time,
                time_extra_raw = EXCLUDED.time_extra_raw,
                period_s = EXCLUDED.period_s,
                tay_ms = EXCLUDED.tay_ms,
                n_pulses = EXCLUDED.n_pulses,
                n_points_win = EXCLUDED.n_points_win,
                dm = EXCLUDED.dm,
                f0 = EXCLUDED.f0,
                f_comp = EXCLUDED.f_comp,
                f_511 = EXCLUDED.f_511,
                win_first_point = EXCLUDED.win_first_point,
                win_last_point = EXCLUDED.win_last_point,
                sumchan = EXCLUDED.sumchan,
                header_raw = EXCLUDED.header_raw
            RETURNING observation_id
            """
        ),
        {
            **observation_row,
            "header_raw": _json_dumps(observation_row["header_raw"]),
        },
    ).one()

    return int(row.observation_id)


def _upsert_container(
    conn,
    container_row: dict[str, Any],
) -> tuple[int, Path]:
    row = conn.execute(
        text(
            """
            INSERT INTO container (
                pulsar_id,
                kind,
                version,
                filepath,
                checksum,
                created_at,
                notes
            )
            VALUES (
                :pulsar_id,
                :kind,
                :version,
                :filepath,
                :checksum,
                NOW(),
                :notes
            )
            ON CONFLICT (pulsar_id, kind, version)
            DO UPDATE SET
                filepath = EXCLUDED.filepath,
                checksum = COALESCE(EXCLUDED.checksum, container.checksum),
                notes = EXCLUDED.notes
            RETURNING container_id, filepath
            """
        ),
        container_row,
    ).one()

    return int(row.container_id), Path(row.filepath)


def _upsert_container_dataset(
    conn,
    dataset_row: dict[str, Any],
) -> int:
    row = conn.execute(
        text(
            """
            INSERT INTO container_dataset (
                container_id,
                dataset_key,
                role,
                dtype,
                shape,
                created_at
            )
            VALUES (
                :container_id,
                :dataset_key,
                :role,
                :dtype,
                CAST(:shape AS JSONB),
                NOW()
            )
            ON CONFLICT (container_id, dataset_key)
            DO UPDATE SET
                role = EXCLUDED.role,
                dtype = EXCLUDED.dtype,
                shape = EXCLUDED.shape
            RETURNING dataset_id
            """
        ),
        {
            **dataset_row,
            "shape": _json_dumps(dataset_row["shape"]) if dataset_row["shape"] is not None else None,
        },
    ).one()

    return int(row.dataset_id)


def _update_observation_dataset_refs(
    conn,
    observation_id: int,
    pulses_dataset_id: int,
    avgprof_dataset_id: int,
) -> None:
    conn.execute(
        text(
            """
            UPDATE observation
            SET
                pulses_dataset_id = :pulses_dataset_id,
                avgprof_dataset_id = :avgprof_dataset_id
            WHERE observation_id = :observation_id
            """
        ),
        {
            "observation_id": int(observation_id),
            "pulses_dataset_id": int(pulses_dataset_id),
            "avgprof_dataset_id": int(avgprof_dataset_id),
        },
    )


def _require_group_for_dataset(h5: h5py.File, dataset_key: str):
    path_obj = PurePosixPath(dataset_key)
    group_path = str(path_obj.parent)

    if group_path in ("", "."):
        return h5

    return h5.require_group(group_path.lstrip("/"))


def _write_hdf5_dataset(
    container_path: Path,
    dataset_key: str,
    array: np.ndarray,
    *,
    overwrite: bool = False,
) -> dict[str, Any]:
    arr = np.asarray(array)
    container_path.parent.mkdir(parents=True, exist_ok=True)

    existed_before = False
    replaced_existing = False

    with h5py.File(container_path, "a") as h5:
        if dataset_key in h5:
            existed_before = True
            if overwrite:
                del h5[dataset_key]
                replaced_existing = True
            else:
                ds = h5[dataset_key]
                return {
                    "dtype": str(ds.dtype),
                    "shape": [int(x) for x in ds.shape],
                    "existed_before": True,
                    "replaced_existing": False,
                }

        group = _require_group_for_dataset(h5, dataset_key)
        ds_name = PurePosixPath(dataset_key).name

        if arr.ndim >= 1:
            ds = group.create_dataset(
                ds_name,
                data=arr,
                compression="gzip",
                compression_opts=4,
            )
        else:
            ds = group.create_dataset(ds_name, data=arr)

        return {
            "dtype": str(ds.dtype),
            "shape": [int(x) for x in ds.shape],
            "existed_before": existed_before,
            "replaced_existing": replaced_existing,
        }


def _delete_hdf5_dataset_if_exists(container_path: Path, dataset_key: str) -> None:
    if not container_path.exists():
        return

    with h5py.File(container_path, "a") as h5:
        if dataset_key in h5:
            del h5[dataset_key]


def _ingest_one_with_connection(
    conn,
    profile_path: Path,
    raw_data_root: Path,
    container_root: Path,
    overwrite_container: bool,
    atnf_cache: dict[str, dict[str, Any]] | None = None,
) -> IngestResult:
    parsed = load_profiles_txt(profile_path)

    source_name_raw = _extract_source_name_from_path(
        profile_path=profile_path,
        raw_data_root=raw_data_root,
    )
    atnf_row = None if atnf_cache is None else atnf_cache.get(source_name_raw)

    pulsar_row = _build_pulsar_row_from_atnf_or_raw(
        source_name_raw=source_name_raw,
        atnf_row=atnf_row,
    )
    pulsar_id, pulsar_name = _upsert_pulsar(conn, pulsar_row)
    _ensure_atnf_ephemeris(conn, pulsar_id=pulsar_id, atnf_row=atnf_row)

    raw_checksum = file_sha256(profile_path)
    raw_file_row = build_raw_file_row(parsed, checksum=raw_checksum)
    raw_file_id = _upsert_raw_file(conn, raw_file_row)

    observation_row = build_observation_row(
        parsed=parsed,
        pulsar_id=pulsar_id,
        raw_file_id=raw_file_id,
        pulses_dataset_id=None,
        avgprof_dataset_id=None,
    )
    observation_id = _upsert_observation(conn, observation_row)

    container_path = _build_pulsar_container_path(
        container_root=container_root,
        pulsar_name=pulsar_name,
        kind=CONTAINER_KIND,
        version=CONTAINER_VERSION,
        suffix=CONTAINER_SUFFIX,
    )
    container_row = build_container_row(
        pulsar_id=pulsar_id,
        filepath=container_path,
        kind=CONTAINER_KIND,
        version=CONTAINER_VERSION,
        checksum=None,
        notes="raw PulseViewer sessions container; /sessions/<observation_id>/{pulses,avg_profile}",
    )
    container_id, container_path = _upsert_container(conn, container_row)

    pulses_dataset_key = make_dataset_key(observation_id, "pulses")
    avgprof_dataset_key = make_dataset_key(observation_id, "avg_profile")

    avg_profile = build_avg_profile(parsed)

    pulses_dataset_row = build_container_dataset_row(
        container_id=container_id,
        dataset_key=pulses_dataset_key,
        role="pulses",
        array=parsed.raw_data_pulses,
    )
    avgprof_dataset_row = build_container_dataset_row(
        container_id=container_id,
        dataset_key=avgprof_dataset_key,
        role="avg_profile",
        array=avg_profile,
    )

    pulses_dataset_id = _upsert_container_dataset(conn, pulses_dataset_row)
    avgprof_dataset_id = _upsert_container_dataset(conn, avgprof_dataset_row)

    _update_observation_dataset_refs(
        conn,
        observation_id=observation_id,
        pulses_dataset_id=pulses_dataset_id,
        avgprof_dataset_id=avgprof_dataset_id,
    )

    pulses_write_info = None
    avgprof_write_info = None
    try:
        pulses_write_info = _write_hdf5_dataset(
            container_path=container_path,
            dataset_key=pulses_dataset_key,
            array=parsed.raw_data_pulses,
            overwrite=overwrite_container,
        )
        avgprof_write_info = _write_hdf5_dataset(
            container_path=container_path,
            dataset_key=avgprof_dataset_key,
            array=avg_profile,
            overwrite=overwrite_container,
        )
    except Exception:
        if pulses_write_info is not None and not pulses_write_info["existed_before"]:
            _delete_hdf5_dataset_if_exists(container_path, pulses_dataset_key)
        if avgprof_write_info is not None and not avgprof_write_info["existed_before"]:
            _delete_hdf5_dataset_if_exists(container_path, avgprof_dataset_key)
        raise

    raw_relative_path = _extract_raw_relative_path(profile_path, raw_data_root).as_posix()

    return IngestResult(
        profile_path=profile_path,
        raw_data_root=raw_data_root,
        source_name_raw=source_name_raw,
        pulsar_name=pulsar_name,
        raw_relative_path=raw_relative_path,
        raw_file_id=raw_file_id,
        observation_id=observation_id,
        container_id=container_id,
        pulses_dataset_id=pulses_dataset_id,
        avgprof_dataset_id=avgprof_dataset_id,
        container_path=container_path,
        pulses_dataset_key=pulses_dataset_key,
        avgprof_dataset_key=avgprof_dataset_key,
    )


def ingest_one(
    profile_path: str | Path,
    raw_data_root: str | Path | None = None,
    container_root: str | Path | None = None,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> IngestResult:
    profile_path = _expand_path(profile_path)
    raw_data_root = _get_raw_data_root(raw_data_root)
    container_root = _get_container_root(container_root)

    source_name_raw = _extract_source_name_from_path(
        profile_path=profile_path,
        raw_data_root=raw_data_root,
    )
    atnf_cache = _prepare_atnf_cache(
        [source_name_raw],
        require_atnf=require_atnf,
    )

    engine = _make_engine()
    try:
        with engine.begin() as conn:
            result = _ingest_one_with_connection(
                conn=conn,
                profile_path=profile_path,
                raw_data_root=raw_data_root,
                container_root=container_root,
                overwrite_container=overwrite_container,
                atnf_cache=atnf_cache,
            )
    finally:
        engine.dispose()

    return result


def iter_profile_files_for_pulsar(
    raw_data_root: str | Path,
    pulsar_name: str,
    recursive: bool = True,
) -> list[Path]:
    raw_data_root = _get_raw_data_root(raw_data_root)
    pulsar_name = _normalize_pulsar_name(pulsar_name)
    pulsar_dir = raw_data_root / pulsar_name

    if not pulsar_dir.exists():
        return []

    pattern = "**/*_profiles.txt" if recursive else "*_profiles.txt"
    return sorted(p for p in pulsar_dir.glob(pattern) if p.is_file())


def iter_profile_files_for_pulsars(
    raw_data_root: str | Path,
    target_pulsars: Sequence[str] | None = None,
    recursive: bool = True,
) -> list[Path]:
    raw_data_root = _get_raw_data_root(raw_data_root)
    target = _normalize_target_pulsars(target_pulsars)

    files: list[Path] = []
    for pulsar_name in target:
        files.extend(
            iter_profile_files_for_pulsar(
                raw_data_root=raw_data_root,
                pulsar_name=pulsar_name,
                recursive=recursive,
            )
        )
    return sorted(files)


def iter_profile_files(
    raw_data_root: str | Path,
    recursive: bool = True,
) -> list[Path]:
    raw_data_root = _get_raw_data_root(raw_data_root)
    pattern = "**/*_profiles.txt" if recursive else "*_profiles.txt"
    return sorted(p for p in raw_data_root.glob(pattern) if p.is_file())


def ingest_many(
    profile_paths: Iterable[str | Path],
    raw_data_root: str | Path | None = None,
    container_root: str | Path | None = None,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> list[IngestResult]:
    raw_data_root = _get_raw_data_root(raw_data_root)
    container_root = _get_container_root(container_root)

    resolved_paths = [_expand_path(path) for path in profile_paths]
    raw_source_names = [
        _extract_source_name_from_path(
            profile_path=path,
            raw_data_root=raw_data_root,
        )
        for path in resolved_paths
    ]
    atnf_cache = _prepare_atnf_cache(
        raw_source_names,
        require_atnf=require_atnf,
    )

    results: list[IngestResult] = []
    engine = _make_engine()
    try:
        for path in resolved_paths:
            with engine.begin() as conn:
                result = _ingest_one_with_connection(
                    conn=conn,
                    profile_path=path,
                    raw_data_root=raw_data_root,
                    container_root=container_root,
                    overwrite_container=overwrite_container,
                    atnf_cache=atnf_cache,
                )
            results.append(result)
    finally:
        engine.dispose()

    return results


def ingest_pulsar(
    pulsar_name: str,
    raw_data_root: str | Path | None = None,
    container_root: str | Path | None = None,
    recursive: bool = True,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> list[IngestResult]:
    raw_data_root = _get_raw_data_root(raw_data_root)
    files = iter_profile_files_for_pulsar(
        raw_data_root=raw_data_root,
        pulsar_name=pulsar_name,
        recursive=recursive,
    )
    return ingest_many(
        profile_paths=files,
        raw_data_root=raw_data_root,
        container_root=container_root,
        overwrite_container=overwrite_container,
        require_atnf=require_atnf,
    )


def ingest_pulsars(
    raw_data_root: str | Path | None = None,
    target_pulsars: Sequence[str] | None = None,
    container_root: str | Path | None = None,
    recursive: bool = True,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> list[IngestResult]:
    raw_data_root = _get_raw_data_root(raw_data_root)
    files = iter_profile_files_for_pulsars(
        raw_data_root=raw_data_root,
        target_pulsars=target_pulsars,
        recursive=recursive,
    )
    return ingest_many(
        profile_paths=files,
        raw_data_root=raw_data_root,
        container_root=container_root,
        overwrite_container=overwrite_container,
        require_atnf=require_atnf,
    )


def ingest_directory(
    raw_data_root: str | Path,
    container_root: str | Path | None = None,
    recursive: bool = True,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> list[IngestResult]:
    raw_data_root = _get_raw_data_root(raw_data_root)
    files = iter_profile_files(
        raw_data_root=raw_data_root,
        recursive=recursive,
    )
    return ingest_many(
        profile_paths=files,
        raw_data_root=raw_data_root,
        container_root=container_root,
        overwrite_container=overwrite_container,
        require_atnf=require_atnf,
    )


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ingest PulseViewer *_profiles.txt into the new PostgreSQL schema"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    one_parser = subparsers.add_parser("one", help="ingest one *_profiles.txt file")
    one_parser.add_argument("profile_path", type=str)
    one_parser.add_argument("--raw-data-root", type=str, default=None)
    one_parser.add_argument("--container-root", type=str, default=None)
    one_parser.add_argument("--overwrite-container", action="store_true")
    one_parser.add_argument("--require-atnf", action="store_true")

    pulsar_parser = subparsers.add_parser("pulsar", help="ingest all files for one pulsar")
    pulsar_parser.add_argument("pulsar_name", type=str)
    pulsar_parser.add_argument("--raw-data-root", type=str, default=None)
    pulsar_parser.add_argument("--container-root", type=str, default=None)
    pulsar_parser.add_argument("--non-recursive", action="store_true")
    pulsar_parser.add_argument("--overwrite-container", action="store_true")
    pulsar_parser.add_argument("--require-atnf", action="store_true")

    group_parser = subparsers.add_parser("group", help="ingest files for selected pulsars")
    group_parser.add_argument("--raw-data-root", type=str, default=None)
    group_parser.add_argument("--container-root", type=str, default=None)
    group_parser.add_argument("--pulsars", nargs="*", default=None)
    group_parser.add_argument("--non-recursive", action="store_true")
    group_parser.add_argument("--overwrite-container", action="store_true")
    group_parser.add_argument("--require-atnf", action="store_true")

    all_parser = subparsers.add_parser("all", help="ingest all *_profiles.txt under RAW_DATA_ROOT")
    all_parser.add_argument("--raw-data-root", type=str, default=None)
    all_parser.add_argument("--container-root", type=str, default=None)
    all_parser.add_argument("--non-recursive", action="store_true")
    all_parser.add_argument("--overwrite-container", action="store_true")
    all_parser.add_argument("--require-atnf", action="store_true")

    return parser


def main() -> None:
    parser = _build_arg_parser()
    args = parser.parse_args()

    if args.command == "one":
        result = ingest_one(
            profile_path=args.profile_path,
            raw_data_root=args.raw_data_root,
            container_root=args.container_root,
            overwrite_container=args.overwrite_container,
            require_atnf=args.require_atnf,
        )
        print(result)

    elif args.command == "pulsar":
        results = ingest_pulsar(
            pulsar_name=args.pulsar_name,
            raw_data_root=args.raw_data_root,
            container_root=args.container_root,
            recursive=not args.non_recursive,
            overwrite_container=args.overwrite_container,
            require_atnf=args.require_atnf,
        )
        print(f"ingested files: {len(results)}")
        for item in results:
            print(item.profile_path)

    elif args.command == "group":
        results = ingest_pulsars(
            raw_data_root=args.raw_data_root,
            target_pulsars=args.pulsars,
            container_root=args.container_root,
            recursive=not args.non_recursive,
            overwrite_container=args.overwrite_container,
            require_atnf=args.require_atnf,
        )
        print(f"ingested files: {len(results)}")
        for item in results:
            print(item.profile_path)

    elif args.command == "all":
        results = ingest_directory(
            raw_data_root=args.raw_data_root,
            container_root=args.container_root,
            recursive=not args.non_recursive,
            overwrite_container=args.overwrite_container,
            require_atnf=args.require_atnf,
        )
        print(f"ingested files: {len(results)}")
        for item in results:
            print(item.profile_path)


if __name__ == "__main__":
    main()