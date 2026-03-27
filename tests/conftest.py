from __future__ import annotations

import os
from collections.abc import Iterator

import pytest

from pulsar_db.db import get_engine


def _sample_size_from_env() -> int:
    value = os.environ.get("PULSAR_DB_TEST_SAMPLE_SIZE", "3").strip()
    try:
        size = int(value)
    except ValueError as exc:
        raise RuntimeError(
            f"PULSAR_DB_TEST_SAMPLE_SIZE must be an integer, got {value!r}"
        ) from exc

    if size <= 0:
        raise RuntimeError("PULSAR_DB_TEST_SAMPLE_SIZE must be positive")

    return size


@pytest.fixture(scope="session")
def sample_size() -> int:
    return _sample_size_from_env()


@pytest.fixture(scope="session")
def rng_seed() -> int:
    value = os.environ.get("PULSAR_DB_TEST_RANDOM_SEED", "20260326").strip()
    try:
        return int(value)
    except ValueError as exc:
        raise RuntimeError(
            f"PULSAR_DB_TEST_RANDOM_SEED must be an integer, got {value!r}"
        ) from exc


@pytest.fixture(scope="session")
def engine() -> Iterator:
    try:
        engine = get_engine()
        with engine.connect() as conn:
            conn.exec_driver_sql("select 1")
    except Exception as exc:
        pytest.skip(f"Database is unavailable for DB-backed tests: {exc}")

    try:
        yield engine
    finally:
        engine.dispose()
