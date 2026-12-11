"""Тесты offline SQL-схемы Feature Store и идемпотентного backfill."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import psycopg
import pytest

from src.feature_store.scrape_calendar import CalendarDay, upsert_calendar
from src.utils.db import REPO_ROOT, run_sql_file

SQL_FEATURE_STORE = REPO_ROOT / "sql" / "feature_store.sql"


def test_feature_store_sql_defines_tables_comments_and_backfill() -> None:
    sql = SQL_FEATURE_STORE.read_text(encoding="utf-8")
    assert "CREATE TABLE IF NOT EXISTS features.calendar" in sql
    assert "CREATE TABLE IF NOT EXISTS features.post_features_store" in sql
    assert "COMMENT ON TABLE features.post_features_store" in sql
    assert "CREATE OR REPLACE FUNCTION features.backfill_post_features" in sql
    assert "ON CONFLICT (post_key) DO UPDATE" in sql


def test_backfill_and_calendar_postgres_integration() -> None:
    test_dsn = os.environ.get("TEST_DATABASE_URL")
    if not test_dsn:
        pytest.skip("TEST_DATABASE_URL не задан — интеграционный backfill-тест пропущен")

    with psycopg.connect(test_dsn) as conn:
        for fname in ("schema.sql", "layers.sql", "feature_store.sql"):
            run_sql_file(conn, Path(REPO_ROOT / "sql" / fname))
        upsert_calendar(conn, [CalendarDay(date(2026, 11, 4), is_holiday=True, is_short_day=False)])
        with conn.cursor() as cur:
            cur.execute("SELECT features.backfill_post_features(NULL, NULL)")
            n1 = cur.fetchone()[0]
            cur.execute("SELECT features.backfill_post_features(NULL, NULL)")
            n2 = cur.fetchone()[0]
        assert n1 == n2
        conn.rollback()
