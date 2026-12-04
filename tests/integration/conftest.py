"""Общие фикстуры интеграционных тестов: тестовая БД и синтетическая выгрузка панели.

Нужна переменная TEST_DATABASE_URL (в CI — service container postgres:16).
Без неё тесты пропускаются. ВНИМАНИЕ: тесты удаляют схемы raw/cleaned/features/enriched
в тестовой БД — не указывайте здесь рабочую базу.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.utils.db import get_env

SCHEMAS = ("raw", "cleaned", "features", "enriched")
T0 = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
PANEL = "00000000-0000-0000-0000-000000000001"


def _reset(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        for s in SCHEMAS:
            cur.execute(f"DROP SCHEMA IF EXISTS {s} CASCADE")
    conn.commit()


@pytest.fixture
def pg_conn():
    dsn = get_env("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL не задан")
    with psycopg.connect(dsn) as conn:
        _reset(conn)
        yield conn
        conn.rollback()


def _post(cid, post_id, day, *, atts=None, n_photo=1, n_video=0, text="текст поста?",
          is_repost=False, ads=False, text_hash=None):
    return {
        "panel_id": PANEL, "vk_owner_id": -cid, "vk_post_id": post_id, "community_vk_id": cid,
        "published_at": T0 + timedelta(days=day), "first_seen_at": T0 + timedelta(days=day),
        "origin": "backfill", "post_type": "post", "is_pinned": False, "marked_as_ads": ads,
        "is_repost": is_repost, "repost_source_owner_id": None, "repost_source_post_id": None,
        "text": text, "text_norm_hash": text_hash or f"h{cid}_{post_id}",
        "attachments": json.dumps(atts if atts is not None else [{"type": "photo"}]),
        "n_photo": n_photo, "n_video": n_video, "next_target_index": None, "next_due_at": None,
        "missed_targets": 0, "deleted_at": None,
    }


def make_panel(tmp_path):
    """Синтетическая выгрузка в формате parquet; возвращает (папка, ожидания)."""
    communities = [
        {"panel_id": PANEL, "community_vk_id": 1001, "name": "A", "screen_name": None,
         "stratum": "beauty", "size_bucket": "S", "members_at_selection": 5000,
         "selection_seed": 1, "poll_interval_seconds": 3600, "next_poll_at": None,
         "last_poll_at": None, "last_seen_post_id": None, "backfill_done_at": None,
         "ext_backfill_done_at": None, "excluded_at": None, "excluded_reason": None},
        {"panel_id": PANEL, "community_vk_id": 1002, "name": "B", "screen_name": None,
         "stratum": "auto", "size_bucket": "XL", "members_at_selection": 2_000_000,
         "selection_seed": 2, "poll_interval_seconds": 3600, "next_poll_at": None,
         "last_poll_at": None, "last_seen_post_id": None, "backfill_done_at": None,
         "ext_backfill_done_at": None, "excluded_at": None, "excluded_reason": None},
    ]
    posts, finals = [], {}

    def add(post, final=None):
        posts.append(post)
        if final is not None:
            finals[(post["community_vk_id"], post["vk_post_id"])] = final

    clip = [{"type": "video", "video_type": "short_video", "duration": 15}]
    video = [{"type": "video", "video_type": "video", "duration": 60}]
    # A: 12 зрелых фото-постов, L = 10, R = 0..11, V = 1000 * (i + 1)
    for i in range(12):
        add(_post(1001, 100 + i, i), (1000 * (i + 1), 10, i, 1))
    # A: репост, реклама, L ниже порога, клип, повтор текста, без просмотров
    add(_post(1001, 200, 3, is_repost=True), (500, 50, 50, 0))
    add(_post(1001, 201, 3, ads=True), (500, 50, 50, 0))
    add(_post(1001, 202, 4), (500, 5, 5, 0))
    add(_post(1001, 203, 5, atts=clip, n_photo=0, n_video=1), (300, 30, 3, 0))
    add(_post(1001, 204, 6, text_hash="h1001_100"), (800, 4, 0, 0))
    add(_post(1001, 205, 6, text="", atts=[], n_photo=0), (None, 12, 1, 0))
    # A: незрелый пост (итоговый замер 3 сут) и пост без замеров
    add(_post(1001, 300, 40), (100, 1, 0, 0))
    add(_post(1001, 301, 41))
    # B: 5 видео-постов — меньше 10, в метки не попадают
    for i in range(5):
        add(_post(1002, 10 + i, i * 2, atts=video, n_photo=0, n_video=1), (5000, 100, 10 + i, 2))

    snaps, sid = [], 1
    for (cid, pid), (v, likes, r, c) in finals.items():
        published = next(p["published_at"] for p in posts if p["vk_post_id"] == pid
                         and p["community_vk_id"] == cid)
        final_age = 3 * 86400 if pid == 300 else 8 * 86400
        for age, k in ((3600, 0.1), (final_age, 1.0)):
            snaps.append({
                "id": sid, "panel_id": PANEL, "vk_owner_id": -cid, "vk_post_id": pid,
                "measured_at": published + timedelta(seconds=age), "age_seconds": age,
                "target_age_h": None, "views": None if v is None else int(v * k),
                "likes": int(likes * k), "reposts": int(r * k), "comments": int(c * k),
                "source": "poll",
            })
            sid += 1
    community_snapshots = [
        {"panel_id": PANEL, "community_vk_id": 1001, "measured_at": T0, "members_count": 5000,
         "is_closed": 0, "deactivated": None},
    ]
    media = [
        {"panel_id": PANEL, "vk_owner_id": -1001, "vk_post_id": 100, "position": 0,
         "kind": "photo", "url": None, "priority": 1, "status": "pending", "http_status": None,
         "phash": None, "sha256": None, "width": None, "height": None, "downloaded_at": None},
    ]
    files = {
        "communities.parquet": communities, "posts.parquet": posts, "snapshots.parquet": snaps,
        "community_snapshots.parquet": community_snapshots, "media.parquet": media,
    }
    out = tmp_path / "panel"
    out.mkdir()
    for name, rows in files.items():
        pq.write_table(pa.Table.from_pylist(rows), out / name)
    manifest = {"rows": {"communities": 2, "posts": len(posts), "snapshots": len(snaps),
                         "community_snapshots": 1, "media": 1}}
    (out / "manifest.json").write_text(json.dumps(manifest))
    expected = {"posts": len(posts), "snapshots": len(snaps), "mature": len(posts) - 2}
    return out, expected
