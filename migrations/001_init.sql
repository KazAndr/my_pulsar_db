BEGIN;

CREATE TABLE pulsar (
    pulsar_id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    psrj TEXT,
    psrb TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_pulsar_name UNIQUE (name),
    CONSTRAINT uq_pulsar_psrj UNIQUE (psrj),
    CONSTRAINT uq_pulsar_psrb UNIQUE (psrb)
);

CREATE TABLE raw_file (
    raw_file_id BIGSERIAL PRIMARY KEY,
    filepath TEXT NOT NULL,
    checksum TEXT,
    size_bytes BIGINT,
    mtime TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_file_filepath UNIQUE (filepath),
    CONSTRAINT chk_raw_file_size_nonnegative
        CHECK (size_bytes IS NULL OR size_bytes >= 0)
);

CREATE TABLE container (
    container_id BIGSERIAL PRIMARY KEY,
    pulsar_id BIGINT NOT NULL REFERENCES pulsar(pulsar_id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    version TEXT NOT NULL,
    filepath TEXT NOT NULL,
    checksum TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    notes TEXT,
    CONSTRAINT uq_container_pulsar_kind_version UNIQUE (pulsar_id, kind, version),
    CONSTRAINT uq_container_filepath UNIQUE (filepath),
    CONSTRAINT chk_container_kind
        CHECK (kind IN ('raw', 'derived'))
);

CREATE TABLE container_dataset (
    dataset_id BIGSERIAL PRIMARY KEY,
    container_id BIGINT NOT NULL REFERENCES container(container_id) ON DELETE CASCADE,
    dataset_key TEXT NOT NULL,
    role TEXT NOT NULL,
    dtype TEXT,
    shape JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_container_dataset_location UNIQUE (container_id, dataset_key),
    CONSTRAINT chk_container_dataset_role
        CHECK (role IN ('pulses', 'avg_profile', 'pulsar_template'))
);

CREATE TABLE pulsar_ephemeris (
    eph_id BIGSERIAL PRIMARY KEY,
    pulsar_id BIGINT NOT NULL REFERENCES pulsar(pulsar_id) ON DELETE CASCADE,
    pepoch DOUBLE PRECISION,
    f0 DOUBLE PRECISION,
    f1 DOUBLE PRECISION,
    dm DOUBLE PRECISION,
    raj_str TEXT,
    decj_str TEXT,
    raj_deg DOUBLE PRECISION,
    decj_deg DOUBLE PRECISION,
    units TEXT,
    source TEXT,
    par_raw TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE observation (
    observation_id BIGSERIAL PRIMARY KEY,
    pulsar_id BIGINT NOT NULL REFERENCES pulsar(pulsar_id) ON DELETE CASCADE,
    raw_file_id BIGINT NOT NULL UNIQUE REFERENCES raw_file(raw_file_id) ON DELETE CASCADE,
    pulses_dataset_id BIGINT UNIQUE REFERENCES container_dataset(dataset_id) ON DELETE SET NULL,
    avgprof_dataset_id BIGINT UNIQUE REFERENCES container_dataset(dataset_id) ON DELETE SET NULL,

    obs_date DATE,
    obs_time TIME,
    time_extra_raw BIGINT,

    period_s DOUBLE PRECISION,
    tay_ms DOUBLE PRECISION,
    n_pulses INTEGER,
    n_points_win INTEGER,
    dm DOUBLE PRECISION,
    f0 DOUBLE PRECISION,
    f_comp DOUBLE PRECISION,
    f_511 DOUBLE PRECISION,
    win_first_point INTEGER,
    win_last_point INTEGER,
    sumchan BOOLEAN,

    header_raw JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_observation_n_pulses_nonnegative
        CHECK (n_pulses IS NULL OR n_pulses >= 0),
    CONSTRAINT chk_observation_n_points_win_nonnegative
        CHECK (n_points_win IS NULL OR n_points_win >= 0),
    CONSTRAINT chk_observation_period_positive
        CHECK (period_s IS NULL OR period_s > 0),
    CONSTRAINT chk_observation_tay_nonnegative
        CHECK (tay_ms IS NULL OR tay_ms >= 0),
    CONSTRAINT chk_observation_window_order
        CHECK (
            win_first_point IS NULL OR
            win_last_point IS NULL OR
            win_last_point >= win_first_point
        ),
    CONSTRAINT chk_observation_dataset_ids_distinct
        CHECK (
            pulses_dataset_id IS NULL OR
            avgprof_dataset_id IS NULL OR
            pulses_dataset_id <> avgprof_dataset_id
        )
);

CREATE TABLE processing_run (
    run_id BIGSERIAL PRIMARY KEY,
    container_id BIGINT NOT NULL REFERENCES container(container_id) ON DELETE CASCADE,
    eph_id BIGINT REFERENCES pulsar_ephemeris(eph_id) ON DELETE SET NULL,
    run_kind TEXT NOT NULL,
    params JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    notes TEXT
);

CREATE TABLE observation_window (
    run_id BIGINT NOT NULL REFERENCES processing_run(run_id) ON DELETE CASCADE,
    observation_id BIGINT NOT NULL REFERENCES observation(observation_id) ON DELETE CASCADE,
    on_start_bin INTEGER,
    on_end_bin INTEGER,
    xcorr_lag DOUBLE PRECISION,
    xcorr_peak DOUBLE PRECISION,
    quality_flag SMALLINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, observation_id),
    CONSTRAINT chk_observation_window_order
        CHECK (
            on_start_bin IS NULL OR
            on_end_bin IS NULL OR
            on_end_bin >= on_start_bin
        )
);

CREATE TABLE observation_noise (
    run_id BIGINT NOT NULL REFERENCES processing_run(run_id) ON DELETE CASCADE,
    observation_id BIGINT NOT NULL REFERENCES observation(observation_id) ON DELETE CASCADE,
    off_mean DOUBLE PRECISION,
    off_rms DOUBLE PRECISION,
    definition JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, observation_id)
);

CREATE INDEX idx_raw_file_checksum
    ON raw_file (checksum);

CREATE INDEX idx_container_pulsar_id
    ON container (pulsar_id);

CREATE INDEX idx_container_checksum
    ON container (checksum);

CREATE INDEX idx_container_dataset_container_id
    ON container_dataset (container_id);

CREATE INDEX idx_container_dataset_role
    ON container_dataset (role);

CREATE INDEX idx_pulsar_ephemeris_pulsar_id
    ON pulsar_ephemeris (pulsar_id);

CREATE INDEX idx_observation_pulsar_id
    ON observation (pulsar_id);

CREATE INDEX idx_observation_obs_date
    ON observation (obs_date);

CREATE INDEX idx_observation_obs_time
    ON observation (obs_time);

CREATE INDEX idx_observation_obs_datetime_like
    ON observation (obs_date, obs_time);

CREATE INDEX idx_observation_dm
    ON observation (dm);

CREATE INDEX idx_observation_f0
    ON observation (f0);

CREATE INDEX idx_observation_header_raw_gin
    ON observation
    USING GIN (header_raw);

CREATE INDEX idx_processing_run_container_id
    ON processing_run (container_id);

CREATE INDEX idx_processing_run_eph_id
    ON processing_run (eph_id);

CREATE INDEX idx_processing_run_kind
    ON processing_run (run_kind);

CREATE INDEX idx_processing_run_params_gin
    ON processing_run
    USING GIN (params);

CREATE INDEX idx_observation_window_observation_id
    ON observation_window (observation_id);

CREATE INDEX idx_observation_noise_observation_id
    ON observation_noise (observation_id);

COMMIT;