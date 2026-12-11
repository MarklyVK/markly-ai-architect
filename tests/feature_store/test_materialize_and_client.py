"""Тесты материализации в Redis (fakeredis) и клиента hit/miss/fallback."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Self

import fakeredis

from src.feature_store.client import FeatureStoreClient
from src.feature_store.materialize import (
    DEFAULT_TTL_SECONDS,
    community_redis_key,
    materialize_all,
    post_redis_key,
)

SAMPLE_POST_ROW = (
    "-100_1",
    "100",
    datetime(2026, 11, 1, 12, 0, tzinfo=UTC),
    "main",
    "image",
    120,
    4.79579,
    1,
    15,
    7,
    1,
    1,
    0,
    "M",
    2,
    10.5,
    1,
    18,
    4.5,
    12,
    "v1",
)

SAMPLE_POST_ROW_2 = (
    "-100_2",
    "100",
    datetime(2026, 11, 2, 9, 0, tzinfo=UTC),
    "main",
    "text",
    45,
    3.82864,
    0,
    12,
    1,
    0,
    0,
    0,
    "M",
    2,
    10.5,
    0,
    7,
    None,
    11,
    "v1",
)

SAMPLE_COMMUNITY_ROW = (
    "100",
    "culture",
    "M",
    36315,
    250,
    240,
    14.5,
    0.004,
    0.003,
    0.025,
    0.021,
    0.002,
    0.001,
    0.15,
)


class _FakeCursor:
    def __init__(self, post_rows: list[tuple[Any, ...]], comm_rows: list[tuple[Any, ...]]) -> None:
        self._post_rows = post_rows
        self._comm_rows = comm_rows
        self._result: list[tuple[Any, ...]] = []
        self.queries: list[str] = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.queries.append(sql)
        if "features.post_features_store" in sql:
            if "ANY(%s)" in sql and params:
                wanted = set(params[0])
                self._result = [r for r in self._post_rows if r[0] in wanted]
            else:
                limit = params[0] if params else len(self._post_rows)
                self._result = self._post_rows[:limit]
        elif "enriched.community_stats" in sql:
            if "community_key = %s" in sql and params:
                self._result = [r for r in self._comm_rows if r[0] == params[0]]
            else:
                limit = params[0] if params else len(self._comm_rows)
                self._result = self._comm_rows[:limit]
        else:
            self._result = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._result)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._result[0] if self._result else None


class _FakeConn:
    def __init__(self, post_rows: list[tuple[Any, ...]], comm_rows: list[tuple[Any, ...]]) -> None:
        self.cur = _FakeCursor(post_rows, comm_rows)

    def cursor(self) -> _FakeCursor:
        return self.cur


def test_materialize_all_writes_hashes_ttl_and_meta() -> None:
    r = fakeredis.FakeRedis(decode_responses=True)
    conn = _FakeConn([SAMPLE_POST_ROW, SAMPLE_POST_ROW_2], [SAMPLE_COMMUNITY_ROW])

    stats = materialize_all(conn, r, feature_version="v1")

    assert stats.post_keys == 2
    assert stats.community_keys == 1
    assert stats.total_keys == 4
    assert r.hget("meta", "feature_version") == "v1"
    assert r.hget("meta", "post_keys") == "2"
    assert r.hget(post_redis_key("-100_1"), "modality") == "image"
    assert r.hget(community_redis_key("100"), "size_bucket") == "M"
    ttl = r.ttl(post_redis_key("-100_1"))
    assert 0 < ttl <= DEFAULT_TTL_SECONDS


def test_client_hit_miss_and_fallback_warms_cache() -> None:
    r = fakeredis.FakeRedis(decode_responses=True)
    conn = _FakeConn([SAMPLE_POST_ROW, SAMPLE_POST_ROW_2], [SAMPLE_COMMUNITY_ROW])

    # Материализуем только первый пост
    materialize_all(conn, r, limit=1)
    conn.cur.queries.clear()

    client = FeatureStoreClient(redis_client=r, pg_conn=conn)

    # Hit в Redis — не должен обращаться к PG
    hit = client.get_post_features("-100_1")
    assert hit is not None
    assert hit["text_len"] == 120
    assert hit["is_holiday"] == 1
    assert conn.cur.queries == []

    # Miss для -100_2 -> fallback в PG + прогрев Redis
    miss = client.get_post_features("-100_2")
    assert miss is not None
    assert miss["hours_since_prev_post"] is None
    assert len(conn.cur.queries) == 1
    assert r.hget(post_redis_key("-100_2"), "modality") == "text"

    # Несуществующий пост -> None
    assert client.get_post_features("-999_999") is None


def test_client_get_many_and_community_fallback() -> None:
    r = fakeredis.FakeRedis(decode_responses=True)
    conn = _FakeConn([SAMPLE_POST_ROW, SAMPLE_POST_ROW_2], [SAMPLE_COMMUNITY_ROW])
    materialize_all(conn, r, limit=1)
    r.delete(community_redis_key("100"))
    conn.cur.queries.clear()

    client = FeatureStoreClient(redis_client=r, pg_conn=conn)
    many = client.get_many(["-100_1", "-100_2", "-999_1"])
    assert set(many) == {"-100_1", "-100_2"}
    assert many["-100_1"]["n_posts_prev_7d"] == 12
    assert many["-100_2"]["n_posts_prev_7d"] == 11

    comm = client.get_community_features("100")
    assert comm is not None
    assert comm["members_at_selection"] == 36315
    assert r.hget(community_redis_key("100"), "stratum") == "culture"
