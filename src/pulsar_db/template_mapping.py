from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np

from pulsar_db.db_mapping import (
    build_container_dataset_row,
    build_container_row,
    file_sha256,
)
from pulsar_db.template_parser import ParsedTemplateFile


TEMPLATE_CONTAINER_KIND = "derived"
TEMPLATE_CONTAINER_VERSION = "templates_v1"
TEMPLATE_CONTAINER_SUFFIX = ".h5"
TEMPLATE_KIND = "avg_profile"


def _format_tay_ms_for_key(tay_ms: float) -> str:
    if tay_ms <= 0:
        raise ValueError(f"tay_ms must be positive, got {tay_ms}")

    return f"{tay_ms:.6f}".rstrip("0").rstrip(".")


def build_template_container_path(
    container_root: str | Path,
    pulsar_name: str,
    *,
    kind: str = TEMPLATE_CONTAINER_KIND,
    version: str = TEMPLATE_CONTAINER_VERSION,
    suffix: str = TEMPLATE_CONTAINER_SUFFIX,
) -> Path:
    root = Path(container_root).expanduser().resolve()
    safe_name = str(pulsar_name).strip().replace("/", "_").replace("\\", "_")
    return (
        root
        / safe_name
        / kind
        / version
        / f"{safe_name}__{kind}__{version}{suffix}"
    ).resolve()


def build_template_dataset_key(
    tay_ms: float,
    *,
    template_kind: str = TEMPLATE_KIND,
) -> str:
    if template_kind != "avg_profile":
        raise ValueError(f"Unsupported template_kind={template_kind!r}")

    tay_str = _format_tay_ms_for_key(tay_ms)
    return f"/templates/tay_{tay_str}/profile"


def build_template_container_row(
    pulsar_id: int,
    container_path: str | Path,
    *,
    notes: str | None = None,
) -> dict[str, Any]:
    return build_container_row(
        pulsar_id=pulsar_id,
        filepath=container_path,
        kind=TEMPLATE_CONTAINER_KIND,
        version=TEMPLATE_CONTAINER_VERSION,
        checksum=None,
        notes=notes or "template profiles container",
    )


def build_template_dataset_row(
    container_id: int,
    dataset_key: str,
    flux_profile: np.ndarray,
) -> dict[str, Any]:
    return build_container_dataset_row(
        container_id=container_id,
        dataset_key=dataset_key,
        role="pulsar_template",
        array=np.asarray(flux_profile, dtype=float),
    )


def build_pulsar_template_row(
    parsed: ParsedTemplateFile,
    pulsar_id: int,
    dataset_id: int,
    *,
    source_checksum: str | None = None,
    template_kind: str = TEMPLATE_KIND,
    is_default: bool = True,
    notes: str | None = None,
) -> dict[str, Any]:
    if parsed.tay_ms is None:
        raise ValueError(f"Template file {parsed.file_path} does not contain valid tay")

    return {
        "pulsar_id": int(pulsar_id),
        "dataset_id": int(dataset_id),
        "tay_ms": float(parsed.tay_ms),
        "n_input_pulses": parsed.n_input_pulses,
        "n_bins": parsed.n_bins,
        "source_file_name": parsed.file_name,
        "source_file_path": str(parsed.file_path),
        "source_checksum": source_checksum or file_sha256(parsed.file_path),
        "source_name_raw": parsed.source_name,
        "template_kind": template_kind,
        "is_default": bool(is_default),
        "notes": notes,
    }