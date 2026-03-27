from __future__ import annotations

import random
from pathlib import Path

import h5py
import numpy as np
from sqlalchemy import text

from pulsar_db.db_mapping import build_avg_profile
from pulsar_db.profiles_parser import load_profiles_txt
from pulsar_db.template_parser import load_template_csv


def _sample_rows(rows: list, sample_size: int, rng_seed: int):
    if not rows:
        return []

    rng = random.Random(rng_seed)
    k = min(sample_size, len(rows))
    return rng.sample(rows, k=k)


def test_random_observation_hdf5_matches_raw_source(engine, sample_size: int, rng_seed: int) -> None:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT
                    o.observation_id,
                    rf.filepath AS raw_file_path,
                    cp.filepath AS pulses_container_path,
                    cdp.dataset_key AS pulses_dataset_key,
                    ca.filepath AS avg_container_path,
                    cda.dataset_key AS avg_dataset_key
                FROM observation o
                JOIN raw_file rf
                  ON rf.raw_file_id = o.raw_file_id
                JOIN container_dataset cdp
                  ON cdp.dataset_id = o.pulses_dataset_id
                JOIN container cp
                  ON cp.container_id = cdp.container_id
                JOIN container_dataset cda
                  ON cda.dataset_id = o.avgprof_dataset_id
                JOIN container ca
                  ON ca.container_id = cda.container_id
                WHERE cdp.role = 'pulses'
                  AND cda.role = 'avg_profile'
                ORDER BY o.observation_id
                """
            )
        ).fetchall()

    selected_rows = _sample_rows(list(rows), sample_size=sample_size, rng_seed=rng_seed)
    assert selected_rows, "No observation rows were found for truth comparison"

    for row in selected_rows:
        raw_file_path = Path(row.raw_file_path)
        assert raw_file_path.exists(), raw_file_path

        parsed = load_profiles_txt(raw_file_path)
        expected_pulses = np.asarray(parsed.raw_data_pulses, dtype=float)
        expected_avg_profile = build_avg_profile(parsed)

        pulses_container_path = Path(row.pulses_container_path)
        avg_container_path = Path(row.avg_container_path)
        assert pulses_container_path.exists(), pulses_container_path
        assert avg_container_path.exists(), avg_container_path
        assert pulses_container_path == avg_container_path

        with h5py.File(pulses_container_path, "r") as h5:
            stored_pulses = np.asarray(h5[row.pulses_dataset_key][:], dtype=float)
            stored_avg_profile = np.asarray(h5[row.avg_dataset_key][:], dtype=float)

        np.testing.assert_allclose(stored_pulses, expected_pulses, rtol=0.0, atol=1e-12)
        np.testing.assert_allclose(
            stored_avg_profile,
            expected_avg_profile,
            rtol=0.0,
            atol=1e-12,
        )


def test_random_template_hdf5_matches_source_csv(engine, sample_size: int, rng_seed: int) -> None:
    with engine.connect() as conn:
        has_template_table = conn.execute(
            text(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = 'public'
                      AND table_name = 'pulsar_template'
                )
                """
            )
        ).scalar_one()

        if not has_template_table:
            return

        rows = conn.execute(
            text(
                """
                SELECT
                    pt.template_id,
                    pt.source_file_path,
                    c.filepath AS container_path,
                    cd.dataset_key
                FROM pulsar_template pt
                JOIN container_dataset cd
                  ON cd.dataset_id = pt.dataset_id
                JOIN container c
                  ON c.container_id = cd.container_id
                WHERE pt.source_file_path IS NOT NULL
                ORDER BY pt.template_id
                """
            )
        ).fetchall()

    selected_rows = _sample_rows(
        list(rows),
        sample_size=sample_size,
        rng_seed=rng_seed + 1,
    )
    if not selected_rows:
        return

    for row in selected_rows:
        source_file_path = Path(row.source_file_path)
        container_path = Path(row.container_path)

        assert source_file_path.exists(), source_file_path
        assert container_path.exists(), container_path

        parsed = load_template_csv(source_file_path)
        expected_profile = np.asarray(parsed.flux_profile, dtype=float)

        with h5py.File(container_path, "r") as h5:
            stored_profile = np.asarray(h5[row.dataset_key][:], dtype=float)

        np.testing.assert_allclose(
            stored_profile,
            expected_profile,
            rtol=0.0,
            atol=1e-12,
        )
