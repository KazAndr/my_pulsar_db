from __future__ import annotations

from pathlib import Path
from pulsar_db.db import get_engine


def apply_sql_file(path: str | Path) -> None:
    sql_path = Path(path)
    if not sql_path.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_path}")

    sql = sql_path.read_text(encoding="utf-8")

    engine = get_engine()
    with engine.begin() as conn:
        conn.exec_driver_sql(sql)