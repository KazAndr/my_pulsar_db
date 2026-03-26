from __future__ import annotations

import pandas as pd
from sqlalchemy import text
from pulsar_db.db import get_engine


def test_connection() -> int:
    engine = get_engine()
    with engine.connect() as conn:
        return conn.execute(text("select 1")).scalar_one()


def list_tables() -> pd.DataFrame:
    sql = text("""
        select table_name
        from information_schema.tables
        where table_schema = 'public'
        order by table_name
    """)
    engine = get_engine()
    with engine.connect() as conn:
        return pd.read_sql(sql, conn)
