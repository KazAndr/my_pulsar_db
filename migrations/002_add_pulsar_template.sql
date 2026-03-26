BEGIN;

CREATE TABLE pulsar_template (
    template_id BIGSERIAL PRIMARY KEY,
    pulsar_id BIGINT NOT NULL REFERENCES pulsar(pulsar_id) ON DELETE CASCADE,
    dataset_id BIGINT NOT NULL UNIQUE REFERENCES container_dataset(dataset_id) ON DELETE CASCADE,

    tay_ms DOUBLE PRECISION NOT NULL,
    n_input_pulses INTEGER,
    n_bins INTEGER NOT NULL,

    source_file_name TEXT,
    source_file_path TEXT,
    source_checksum TEXT,
    source_name_raw TEXT,

    template_kind TEXT NOT NULL DEFAULT 'avg_profile',
    is_default BOOLEAN NOT NULL DEFAULT TRUE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    notes TEXT,

    CONSTRAINT chk_pulsar_template_tay_positive
        CHECK (tay_ms > 0),

    CONSTRAINT chk_pulsar_template_n_input_pulses_nonnegative
        CHECK (n_input_pulses IS NULL OR n_input_pulses >= 0),

    CONSTRAINT chk_pulsar_template_n_bins_positive
        CHECK (n_bins > 0),

    CONSTRAINT chk_pulsar_template_kind
        CHECK (template_kind IN ('avg_profile'))
);

CREATE UNIQUE INDEX uq_pulsar_template_pulsar_tay_kind
    ON pulsar_template (pulsar_id, tay_ms, template_kind);

CREATE INDEX idx_pulsar_template_pulsar_id
    ON pulsar_template (pulsar_id);

CREATE INDEX idx_pulsar_template_tay_ms
    ON pulsar_template (tay_ms);

CREATE INDEX idx_pulsar_template_is_default
    ON pulsar_template (is_default);

COMMIT;