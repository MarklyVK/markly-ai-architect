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

    sample_posts = [
        (
            "-100_1", "100", "2026-11-02 12:00:00+03:00", "main",
            "text", 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, None,
            1, 45, 3.82864, 7, 1, 0, 0, 0, 0, 0, 0,
            12, 1, 0, 0, 0, "culture", "M", 2, 10.5, None, 11, 1,
        ),
        (
            "-100_2", "100", "2026-11-03 15:00:00+03:00", "main",
            "image", 0, 1, 0, 0, 1, 0, 0, 1, 1, 0, 0, 0, None,
            1, 120, 4.79579, 18, 2, 1, 0, 0, 1, 0, 0,
            15, 2, 0, 0, 0, "culture", "M", 2, 10.5, 27.0, 12, 1,
        ),
        (
            "-100_3", "100", "2026-11-04 12:00:00+03:00", "main",
            "image", 0, 1, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0, None,
            1, 90, 4.51086, 14, 1, 0, 1, 0, 0, 0, 0,
            12, 3, 0, 0, 0, "culture", "M", 2, 10.5, 21.0, 13, 1,
        ),
        (
            "-100_4", "100", "2026-11-08 18:00:00+03:00", "clip",
            "clip", 0, 0, 0, 1, 0, 0, 1, 1, 0, 0, 0, 0, 15.0,
            1, 30, 3.43399, 5, 1, 0, 0, 0, 0, 0, 0,
            18, 7, 1, 0, 0, "culture", "M", 2, 10.5, 102.0, 14, 1,
        ),
    ]
    insert_sql = """
        INSERT INTO features.post_features (
            post_key, community_key, published_at, pool,
            modality, mod_text, mod_image, mod_video, mod_clip,
            n_photo, n_video, n_clip, n_attachments,
            has_link, has_poll, has_audio, has_doc, video_duration_s,
            has_text, text_len, log_text_len, n_words, n_lines,
            n_emoji, n_hashtags, n_mentions, n_urls, n_questions, n_exclamations,
            publish_hour, publish_dow, is_weekend, is_repost, marked_as_ads,
            stratum, size_bucket, size_bucket_ord, log_members,
            hours_since_prev_post, n_posts_prev_7d, has_full_7d_history
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
    """

    with psycopg.connect(test_dsn) as conn:
        for fname in ("schema.sql", "layers.sql", "feature_store.sql"):
            run_sql_file(conn, Path(REPO_ROOT / "sql" / fname))
        upsert_calendar(
            conn,
            [
                CalendarDay(date(2026, 11, 3), is_holiday=False, is_short_day=True),
                CalendarDay(date(2026, 11, 4), is_holiday=True, is_short_day=False),
            ],
        )
        with conn.cursor() as cur:
            cur.execute("TRUNCATE features.post_features_store, features.post_features")
            cur.executemany(insert_sql, sample_posts)

            cur.execute("SELECT features.backfill_post_features(NULL, NULL)")
            n1 = cur.fetchone()[0]
            assert n1 == len(sample_posts) > 0

            cur.execute("SELECT features.backfill_post_features(NULL, NULL)")
            n2 = cur.fetchone()[0]
            assert n1 == n2 > 0

            cur.execute("SELECT COUNT(*) FROM features.post_features_store")
            assert cur.fetchone()[0] == len(sample_posts)

            cur.execute("SELECT is_holiday FROM features.post_features_store WHERE post_key = %s", ("-100_3",))
            assert cur.fetchone()[0] == 1

            cur.execute("SELECT is_holiday FROM features.post_features_store WHERE post_key = %s", ("-100_1",))
            assert cur.fetchone()[0] == 0

            cur.execute(
                "SELECT features.backfill_post_features(%s, %s)",
                ("2026-11-03 00:00:00+03:00", "2026-11-05 00:00:00+03:00"),
            )
            n_filtered = cur.fetchone()[0]
            assert n_filtered == 2
        conn.rollback()
