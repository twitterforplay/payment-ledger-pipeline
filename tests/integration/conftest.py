"""Integration fixtures: an isolated, freshly migrated test database.

Tests never touch the dev database, so running pytest cannot wipe demo/Grafana data.
"""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from src.config import get_settings

TEST_DB = "payment_ledger_test"
INIT_SQL = Path(__file__).resolve().parents[2] / "sql" / "init.sql"


@pytest.fixture(scope="session")
def test_dsn() -> str:
    admin_dsn = get_settings().postgres_dsn
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        db = sql.Identifier(TEST_DB)
        conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(db))
        conn.execute(sql.SQL("CREATE DATABASE {}").format(db))

    dsn = make_conninfo(admin_dsn, dbname=TEST_DB)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INIT_SQL.read_text(encoding="utf-8"))  # same migration as production
    return dsn
