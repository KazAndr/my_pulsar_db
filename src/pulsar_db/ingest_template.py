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
from pulsar_db.template_mapping import (
    TEMPLATE_CONTAINER_KIND,
    TEMPLATE_CONTAINER_VERSION,
    TEMPLATE_KIND,
    build_pulsar_template_row,
    build_template_container_path,
    build_template_container_row,
    build_template_dataset_key,
    build_template_dataset_row,
)
from pulsar_db.template_parser import ParsedTemplateFile, load_template_csv


DEFAULT_TARGET_PULSARS = [
    "0301+19",
    "0809+74",
    "0950+08",
    "1112+50",
    "1133+16",
    "1237+25",
]


@dataclass(slots=True)
class IngestTemplateResult:
    template_path: Path
    template_root: Path
    source_name_raw: str
    pulsar_name: str
    raw_relative_path: str
    container_id: int
    dataset_id: int
    template_id: int
    container_path: Path
    dataset_key: str
    tay_ms: float
    n_bins: int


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


def _get_template_root(template_root: str | Path | None = None) -> Path:
    if template_root is not None:
        return _expand_path(template_root)

    for env_name in ("TEMPLATE_ROOT", "TEMPLATE_DATA_ROOT"):
        env_value = os.environ.get(env_name)
        if env_value:
            return _expand_path(env_value)

    raise RuntimeError(
        "Template root is not set. Pass template_root explicitly or define TEMPLATE_ROOT in .env"
    )


def _get_container_root(container_root: str | Path | None = None) -> Path:
    if container_root is not None:
        return _expand_path(container_root)

    env_value = os.environ.get("CONTAINER_ROOT")
    if not env_value:
        raise RuntimeError("CONTAINER_ROOT is not set and was not passed explicitly")
    return _expand_path(env_value)


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False)


def _normalize_name(name: str) -> str:
    return str(name).strip().upper()


def _name_variants(name: str) -> set[str]:
    norm = _normalize_name(name)
    variants = {norm}

    if norm.startswith(("B", "J")) and len(norm) > 1:
        variants.add(norm[1:])

    if norm and norm[0].isdigit():
        variants.add(f"B{norm}")
        variants.add(f"J{norm}")

    return variants


def _ordered_name_variants(name: str) -> list[str]:
    norm = _normalize_name(name)
    if not norm:
        return []

    variants: list[str] = []

    def _add(value: str) -> None:
        if value and value not in variants:
            variants.append(value)

    _add(norm)

    if norm.startswith("B") and len(norm) > 1:
        _add(norm[1:])
        _add(f"J{norm[1:]}")
    elif norm.startswith("J") and len(norm) > 1:
        _add(norm[1:])
        _add(f"B{norm[1:]}")
    elif norm[0].isdigit():
        _add(f"B{norm}")
        _add(f"J{norm}")

    return variants


def _is_name_allowed(name: str, allowed_names: Sequence[str]) -> bool:
    name_variants = _name_variants(name)
    for allowed in allowed_names:
        if name_variants.intersection(_name_variants(allowed)):
            return True
    return False


def _find_existing_pulsar(conn, source_name_raw: str) -> tuple[int, str]:
    variants = _ordered_name_variants(source_name_raw)
    if not variants:
        raise ValueError(f"Invalid pulsar source name: {source_name_raw!r}")

    rows = conn.execute(
        text(
            """
            SELECT
                pulsar_id,
                name,
                psrj,
                psrb
            FROM pulsar
            ORDER BY pulsar_id
            """
        ),
    ).fetchall()

    preferred_raw = variants[0][1:] if variants[0].startswith(("B", "J")) and len(variants[0]) > 1 else variants[0]
    preferred_b = f"B{preferred_raw}"
    preferred_j = f"J{preferred_raw}"
    variant_set = set(variants)

    matches: list[tuple[int, int, str]] = []
    for row in rows:
        row_variants = set()

        for value in (row.name, row.psrj, row.psrb):
            if isinstance(value, str) and value.strip():
                row_variants.update(_name_variants(value))

        if not row_variants.intersection(variant_set):
            continue

        score = 4
        if _normalize_name(row.name) == preferred_b:
            score = 0
        elif _normalize_name(row.psrb) == preferred_b:
            score = 1
        elif _normalize_name(row.name) == preferred_raw:
            score = 2
        elif _normalize_name(row.psrj) == preferred_j:
            score = 3

        matches.append((score, int(row.pulsar_id), str(row.name)))

    if not matches:
        variants_str = ", ".join(variants)
        raise LookupError(
            f"Pulsar for template source {source_name_raw!r} was not found in DB. "
            f"Tried variants: {variants_str}"
        )

    matches.sort()
    _, pulsar_id, pulsar_name = matches[0]
    return pulsar_id, pulsar_name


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


def _upsert_pulsar_template(
    conn,
    template_row: dict[str, Any],
) -> int:
    row = conn.execute(
        text(
            """
            INSERT INTO pulsar_template (
                pulsar_id,
                dataset_id,
                tay_ms,
                n_input_pulses,
                n_bins,
                source_file_name,
                source_file_path,
                source_checksum,
                source_name_raw,
                template_kind,
                is_default,
                created_at,
                notes
            )
            VALUES (
                :pulsar_id,
                :dataset_id,
                :tay_ms,
                :n_input_pulses,
                :n_bins,
                :source_file_name,
                :source_file_path,
                :source_checksum,
                :source_name_raw,
                :template_kind,
                :is_default,
                NOW(),
                :notes
            )
            ON CONFLICT (pulsar_id, tay_ms, template_kind)
            DO UPDATE SET
                dataset_id = EXCLUDED.dataset_id,
                n_input_pulses = EXCLUDED.n_input_pulses,
                n_bins = EXCLUDED.n_bins,
                source_file_name = EXCLUDED.source_file_name,
                source_file_path = EXCLUDED.source_file_path,
                source_checksum = EXCLUDED.source_checksum,
                source_name_raw = EXCLUDED.source_name_raw,
                is_default = EXCLUDED.is_default,
                notes = EXCLUDED.notes
            RETURNING template_id
            """
        ),
        template_row,
    ).one()

    return int(row.template_id)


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


def _extract_template_source_name(
    parsed: ParsedTemplateFile,
    *,
    allowed_pulsars: Sequence[str] | None = None,
) -> str:
    if parsed.source_name is None or not str(parsed.source_name).strip():
        raise ValueError(f"Could not determine source name for template {parsed.file_path}")

    source_name = str(parsed.source_name).strip()

    if allowed_pulsars is not None and not _is_name_allowed(source_name, allowed_pulsars):
        raise ValueError(
            f"Template pulsar {source_name} is not in allowed list: {list(allowed_pulsars)}"
        )

    return source_name


def _extract_relative_path(file_path: Path, root: Path) -> Path:
    try:
        return file_path.relative_to(root)
    except ValueError as exc:
        raise ValueError(
            f"File {file_path} is not inside template_root={root}"
        ) from exc


def _ingest_template_with_connection(
    conn,
    template_path: Path,
    template_root: Path,
    container_root: Path,
    overwrite_container: bool,
    atnf_cache: dict[str, dict[str, Any]] | None = None,
) -> IngestTemplateResult:
    parsed = load_template_csv(template_path)

    source_name_raw = _extract_template_source_name(parsed=parsed)
    atnf_row = None if atnf_cache is None else atnf_cache.get(source_name_raw)

    pulsar_row = _build_pulsar_row_from_atnf_or_raw(
        source_name_raw=source_name_raw,
        atnf_row=atnf_row,
    )
    pulsar_id, pulsar_name = _upsert_pulsar(conn, pulsar_row)
    _ensure_atnf_ephemeris(conn, pulsar_id=pulsar_id, atnf_row=atnf_row)

    if parsed.tay_ms is None:
        raise ValueError(f"Template file {template_path} does not contain valid tay")

    container_path = build_template_container_path(
        container_root=container_root,
        pulsar_name=pulsar_name,
        kind=TEMPLATE_CONTAINER_KIND,
        version=TEMPLATE_CONTAINER_VERSION,
    )
    container_row = build_template_container_row(
        pulsar_id=pulsar_id,
        container_path=container_path,
        notes="template profiles container",
    )
    container_id, container_path = _upsert_container(conn, container_row)

    dataset_key = build_template_dataset_key(
        tay_ms=parsed.tay_ms,
        template_kind=TEMPLATE_KIND,
    )
    dataset_row = build_template_dataset_row(
        container_id=container_id,
        dataset_key=dataset_key,
        flux_profile=parsed.flux_profile,
    )
    dataset_id = _upsert_container_dataset(conn, dataset_row)

    template_row = build_pulsar_template_row(
        parsed=parsed,
        pulsar_id=pulsar_id,
        dataset_id=dataset_id,
        template_kind=TEMPLATE_KIND,
        is_default=True,
        notes="imported from template csv",
    )
    template_id = _upsert_pulsar_template(conn, template_row)

    write_info = None
    try:
        write_info = _write_hdf5_dataset(
            container_path=container_path,
            dataset_key=dataset_key,
            array=parsed.flux_profile,
            overwrite=overwrite_container,
        )
    except Exception:
        if write_info is not None and not write_info["existed_before"]:
            _delete_hdf5_dataset_if_exists(container_path, dataset_key)
        raise

    raw_relative_path = _extract_relative_path(template_path, template_root).as_posix()

    return IngestTemplateResult(
        template_path=template_path,
        template_root=template_root,
        source_name_raw=source_name_raw,
        pulsar_name=pulsar_name,
        raw_relative_path=raw_relative_path,
        container_id=container_id,
        dataset_id=dataset_id,
        template_id=template_id,
        container_path=container_path,
        dataset_key=dataset_key,
        tay_ms=float(parsed.tay_ms),
        n_bins=parsed.n_bins,
    )


def _ingest_template_existing_pulsar_with_connection(
    conn,
    template_path: Path,
    template_root: Path,
    container_root: Path,
    overwrite_container: bool,
) -> IngestTemplateResult:
    parsed = load_template_csv(template_path)

    source_name_raw = _extract_template_source_name(parsed=parsed)
    pulsar_id, pulsar_name = _find_existing_pulsar(
        conn=conn,
        source_name_raw=source_name_raw,
    )

    if parsed.tay_ms is None:
        raise ValueError(f"Template file {template_path} does not contain valid tay")

    container_path = build_template_container_path(
        container_root=container_root,
        pulsar_name=pulsar_name,
        kind=TEMPLATE_CONTAINER_KIND,
        version=TEMPLATE_CONTAINER_VERSION,
    )
    container_row = build_template_container_row(
        pulsar_id=pulsar_id,
        container_path=container_path,
        notes="template profiles container",
    )
    container_id, container_path = _upsert_container(conn, container_row)

    dataset_key = build_template_dataset_key(
        tay_ms=parsed.tay_ms,
        template_kind=TEMPLATE_KIND,
    )
    dataset_row = build_template_dataset_row(
        container_id=container_id,
        dataset_key=dataset_key,
        flux_profile=parsed.flux_profile,
    )
    dataset_id = _upsert_container_dataset(conn, dataset_row)

    template_row = build_pulsar_template_row(
        parsed=parsed,
        pulsar_id=pulsar_id,
        dataset_id=dataset_id,
        template_kind=TEMPLATE_KIND,
        is_default=True,
        notes="imported from template csv",
    )
    template_id = _upsert_pulsar_template(conn, template_row)

    write_info = None
    try:
        write_info = _write_hdf5_dataset(
            container_path=container_path,
            dataset_key=dataset_key,
            array=parsed.flux_profile,
            overwrite=overwrite_container,
        )
    except Exception:
        if write_info is not None and not write_info["existed_before"]:
            _delete_hdf5_dataset_if_exists(container_path, dataset_key)
        raise

    raw_relative_path = _extract_relative_path(template_path, template_root).as_posix()

    return IngestTemplateResult(
        template_path=template_path,
        template_root=template_root,
        source_name_raw=source_name_raw,
        pulsar_name=pulsar_name,
        raw_relative_path=raw_relative_path,
        container_id=container_id,
        dataset_id=dataset_id,
        template_id=template_id,
        container_path=container_path,
        dataset_key=dataset_key,
        tay_ms=float(parsed.tay_ms),
        n_bins=parsed.n_bins,
    )


def ingest_template_one(
    template_path: str | Path,
    template_root: str | Path | None = None,
    container_root: str | Path | None = None,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> IngestTemplateResult:
    template_path = _expand_path(template_path)
    template_root = _get_template_root(template_root)
    container_root = _get_container_root(container_root)

    parsed = load_template_csv(template_path)
    source_name_raw = _extract_template_source_name(parsed=parsed)
    atnf_cache = _prepare_atnf_cache(
        [source_name_raw],
        require_atnf=require_atnf,
    )

    engine = _make_engine()
    try:
        with engine.begin() as conn:
            result = _ingest_template_with_connection(
                conn=conn,
                template_path=template_path,
                template_root=template_root,
                container_root=container_root,
                overwrite_container=overwrite_container,
                atnf_cache=atnf_cache,
            )
    finally:
        engine.dispose()

    return result


def ingest_template_one_existing_pulsar(
    template_path: str | Path,
    template_root: str | Path | None = None,
    container_root: str | Path | None = None,
    overwrite_container: bool = False,
) -> IngestTemplateResult:
    template_path = _expand_path(template_path)
    template_root = _get_template_root(template_root)
    container_root = _get_container_root(container_root)

    engine = _make_engine()
    try:
        with engine.begin() as conn:
            result = _ingest_template_existing_pulsar_with_connection(
                conn=conn,
                template_path=template_path,
                template_root=template_root,
                container_root=container_root,
                overwrite_container=overwrite_container,
            )
    finally:
        engine.dispose()

    return result


def iter_template_files(
    template_root: str | Path,
    recursive: bool = True,
) -> list[Path]:
    root = _get_template_root(template_root)
    pattern = "**/*.csv" if recursive else "*.csv"
    return sorted(p for p in root.glob(pattern) if p.is_file())


def iter_template_files_for_pulsars(
    template_root: str | Path,
    target_pulsars: Sequence[str] | None = None,
    recursive: bool = True,
) -> list[Path]:
    root = _get_template_root(template_root)
    target = DEFAULT_TARGET_PULSARS if target_pulsars is None else list(target_pulsars)

    files = iter_template_files(root, recursive=recursive)
    selected: list[Path] = []

    for path in files:
        parsed = load_template_csv(path)
        source_name = _extract_template_source_name(parsed=parsed, allowed_pulsars=target)
        if _is_name_allowed(source_name, target):
            selected.append(path)

    return selected


def ingest_template_many(
    template_paths: Iterable[str | Path],
    template_root: str | Path | None = None,
    container_root: str | Path | None = None,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> list[IngestTemplateResult]:
    template_root = _get_template_root(template_root)
    container_root = _get_container_root(container_root)

    resolved_paths = [_expand_path(path) for path in template_paths]
    raw_source_names = []

    for path in resolved_paths:
        parsed = load_template_csv(path)
        raw_source_names.append(_extract_template_source_name(parsed=parsed))

    atnf_cache = _prepare_atnf_cache(
        raw_source_names,
        require_atnf=require_atnf,
    )

    results: list[IngestTemplateResult] = []
    engine = _make_engine()

    try:
        for path in resolved_paths:
            with engine.begin() as conn:
                result = _ingest_template_with_connection(
                    conn=conn,
                    template_path=path,
                    template_root=template_root,
                    container_root=container_root,
                    overwrite_container=overwrite_container,
                    atnf_cache=atnf_cache,
                )
            results.append(result)
    finally:
        engine.dispose()

    return results


def ingest_template_many_existing_pulsars(
    template_paths: Iterable[str | Path],
    template_root: str | Path | None = None,
    container_root: str | Path | None = None,
    overwrite_container: bool = False,
) -> list[IngestTemplateResult]:
    template_root = _get_template_root(template_root)
    container_root = _get_container_root(container_root)

    resolved_paths = [_expand_path(path) for path in template_paths]

    results: list[IngestTemplateResult] = []
    engine = _make_engine()

    try:
        for path in resolved_paths:
            with engine.begin() as conn:
                result = _ingest_template_existing_pulsar_with_connection(
                    conn=conn,
                    template_path=path,
                    template_root=template_root,
                    container_root=container_root,
                    overwrite_container=overwrite_container,
                )
            results.append(result)
    finally:
        engine.dispose()

    return results


def ingest_template_directory(
    template_root: str | Path | None = None,
    target_pulsars: Sequence[str] | None = None,
    container_root: str | Path | None = None,
    recursive: bool = True,
    overwrite_container: bool = False,
    require_atnf: bool = False,
) -> list[IngestTemplateResult]:
    template_root = _get_template_root(template_root)

    if target_pulsars is None:
        files = iter_template_files(template_root=template_root, recursive=recursive)
    else:
        files = iter_template_files_for_pulsars(
            template_root=template_root,
            target_pulsars=target_pulsars,
            recursive=recursive,
        )

    return ingest_template_many(
        template_paths=files,
        template_root=template_root,
        container_root=container_root,
        overwrite_container=overwrite_container,
        require_atnf=require_atnf,
    )


def ingest_template_directory_existing_pulsars(
    template_root: str | Path | None = None,
    target_pulsars: Sequence[str] | None = None,
    container_root: str | Path | None = None,
    recursive: bool = True,
    overwrite_container: bool = False,
) -> list[IngestTemplateResult]:
    template_root = _get_template_root(template_root)

    if target_pulsars is None:
        files = iter_template_files(template_root=template_root, recursive=recursive)
    else:
        files = iter_template_files_for_pulsars(
            template_root=template_root,
            target_pulsars=target_pulsars,
            recursive=recursive,
        )

    return ingest_template_many_existing_pulsars(
        template_paths=files,
        template_root=template_root,
        container_root=container_root,
        overwrite_container=overwrite_container,
    )


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ingest pulsar template csv files into PostgreSQL + HDF5"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    one_parser = subparsers.add_parser("one", help="ingest one template csv")
    one_parser.add_argument("template_path", type=str)
    one_parser.add_argument("--template-root", type=str, default=None)
    one_parser.add_argument("--container-root", type=str, default=None)
    one_parser.add_argument("--overwrite-container", action="store_true")
    one_parser.add_argument("--require-atnf", action="store_true")

    group_parser = subparsers.add_parser("group", help="ingest templates for selected pulsars")
    group_parser.add_argument("--template-root", type=str, default=None)
    group_parser.add_argument("--container-root", type=str, default=None)
    group_parser.add_argument("--pulsars", nargs="*", default=None)
    group_parser.add_argument("--non-recursive", action="store_true")
    group_parser.add_argument("--overwrite-container", action="store_true")
    group_parser.add_argument("--require-atnf", action="store_true")

    all_parser = subparsers.add_parser("all", help="ingest all template csv files")
    all_parser.add_argument("--template-root", type=str, default=None)
    all_parser.add_argument("--container-root", type=str, default=None)
    all_parser.add_argument("--non-recursive", action="store_true")
    all_parser.add_argument("--overwrite-container", action="store_true")
    all_parser.add_argument("--require-atnf", action="store_true")

    return parser


def main() -> None:
    parser = _build_arg_parser()
    args = parser.parse_args()

    if args.command == "one":
        result = ingest_template_one(
            template_path=args.template_path,
            template_root=args.template_root,
            container_root=args.container_root,
            overwrite_container=args.overwrite_container,
            require_atnf=args.require_atnf,
        )
        print(result)

    elif args.command == "group":
        results = ingest_template_directory(
            template_root=args.template_root,
            target_pulsars=args.pulsars,
            container_root=args.container_root,
            recursive=not args.non_recursive,
            overwrite_container=args.overwrite_container,
            require_atnf=args.require_atnf,
        )
        print(f"ingested templates: {len(results)}")
        for item in results:
            print(item.template_path)

    elif args.command == "all":
        results = ingest_template_directory(
            template_root=args.template_root,
            target_pulsars=None,
            container_root=args.container_root,
            recursive=not args.non_recursive,
            overwrite_container=args.overwrite_container,
            require_atnf=args.require_atnf,
        )
        print(f"ingested templates: {len(results)}")
        for item in results:
            print(item.template_path)


if __name__ == "__main__":
    main()
