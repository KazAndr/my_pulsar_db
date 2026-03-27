from __future__ import annotations

from sqlalchemy import text


def test_observation_dataset_links_are_consistent(engine) -> None:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT
                    COUNT(*) AS n_observations,
                    COUNT(*) FILTER (WHERE o.pulses_dataset_id IS NULL) AS missing_pulses_dataset_id,
                    COUNT(*) FILTER (WHERE o.avgprof_dataset_id IS NULL) AS missing_avgprof_dataset_id,
                    COUNT(*) FILTER (
                        WHERE cdp.dataset_id IS NULL OR cdp.role <> 'pulses'
                    ) AS bad_pulses_link,
                    COUNT(*) FILTER (
                        WHERE cda.dataset_id IS NULL OR cda.role <> 'avg_profile'
                    ) AS bad_avg_link,
                    COUNT(*) FILTER (
                        WHERE cdp.shape IS NULL
                           OR jsonb_array_length(cdp.shape) <> 2
                           OR (cdp.shape->>0)::INT <> o.n_pulses
                           OR (cdp.shape->>1)::INT <> o.n_points_win
                    ) AS bad_pulses_shape,
                    COUNT(*) FILTER (
                        WHERE cda.shape IS NULL
                           OR jsonb_array_length(cda.shape) <> 1
                           OR (cda.shape->>0)::INT <> o.n_points_win
                    ) AS bad_avg_shape
                FROM observation o
                LEFT JOIN container_dataset cdp
                  ON cdp.dataset_id = o.pulses_dataset_id
                LEFT JOIN container_dataset cda
                  ON cda.dataset_id = o.avgprof_dataset_id
                """
            )
        ).one()

    assert row.n_observations > 0
    assert row.missing_pulses_dataset_id == 0
    assert row.missing_avgprof_dataset_id == 0
    assert row.bad_pulses_link == 0
    assert row.bad_avg_link == 0
    assert row.bad_pulses_shape == 0
    assert row.bad_avg_shape == 0


def test_template_dataset_links_are_consistent(engine) -> None:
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

        row = conn.execute(
            text(
                """
                SELECT
                    COUNT(*) AS n_templates,
                    COUNT(*) FILTER (
                        WHERE cd.dataset_id IS NULL OR cd.role <> 'pulsar_template'
                    ) AS bad_dataset_role,
                    COUNT(*) FILTER (
                        WHERE cd.shape IS NULL
                           OR jsonb_array_length(cd.shape) <> 1
                           OR (cd.shape->>0)::INT <> pt.n_bins
                    ) AS bad_shape,
                    COUNT(*) FILTER (
                        WHERE c.container_id IS NULL
                           OR c.kind <> 'derived'
                    ) AS bad_container
                FROM pulsar_template pt
                LEFT JOIN container_dataset cd
                  ON cd.dataset_id = pt.dataset_id
                LEFT JOIN container c
                  ON c.container_id = cd.container_id
                """
            )
        ).one()

    if row.n_templates == 0:
        return

    assert row.bad_dataset_role == 0
    assert row.bad_shape == 0
    assert row.bad_container == 0
