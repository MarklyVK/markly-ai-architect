"""Python API для чтения признаков из online Redis с фоллбэком в offline PostgreSQL."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

import redis

from src.feature_store.materialize import (
    COMMUNITY_COLUMNS,
    DEFAULT_TTL_SECONDS,
    POST_COLUMNS,
    community_redis_key,
    encode_hash_mapping,
    get_redis_client,
    post_redis_key,
)
from src.utils.db import connect

log = logging.getLogger(__name__)

DEFAULT_REDIS_TIMEOUT_S = 1.5
_REDIS_TRANSIENT_ERRORS = (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError)

_POST_INT_FIELDS = {
    "text_len",
    "has_link",
    "publish_hour",
    "publish_dow",
    "is_weekend",
    "is_holiday",
    "is_short_day",
    "size_bucket_ord",
    "n_attachments",
    "n_words",
    "n_posts_prev_7d",
}
_POST_FLOAT_FIELDS = {"log_text_len", "log_members", "hours_since_prev_post"}

_COMMUNITY_INT_FIELDS = {"members_at_selection", "n_posts_mature", "n_posts_with_views"}
_COMMUNITY_FLOAT_FIELDS = {
    "posts_per_week",
    "mean_rho_r",
    "median_rho_r",
    "mean_rho_l",
    "median_rho_l",
    "mean_rho_c",
    "median_rho_c",
    "median_r_per_l",
}


def _decode_mapping(
    raw: dict[str | bytes, str | bytes],
    int_fields: set[str],
    float_fields: set[str],
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for raw_k, raw_v in raw.items():
        k = raw_k.decode("utf-8") if isinstance(raw_k, bytes) else str(raw_k)
        v = raw_v.decode("utf-8") if isinstance(raw_v, bytes) else str(raw_v)
        if v == "":
            out[k] = None
        elif k in int_fields:
            out[k] = int(v)
        elif k in float_fields:
            out[k] = float(v)
        else:
            out[k] = v
    return out


class FeatureStoreClient:
    """Клиент online-хранилища признаков (Redis -> PostgreSQL fallback)."""

    def __init__(
        self,
        redis_client: redis.Redis | None = None,
        pg_conn: Any | None = None,
        ttl_seconds: int = DEFAULT_TTL_SECONDS,
    ) -> None:
        self._redis = redis_client
        self._pg_conn = pg_conn
        self._ttl = ttl_seconds

    def _get_redis(self) -> redis.Redis | None:
        if self._redis is None:
            try:
                self._redis = get_redis_client(
                    socket_connect_timeout=DEFAULT_REDIS_TIMEOUT_S,
                    socket_timeout=DEFAULT_REDIS_TIMEOUT_S,
                )
            except RuntimeError:
                return None
        return self._redis

    def _fetch_posts_from_pg(self, post_keys: Sequence[str]) -> dict[str, dict[str, Any]]:
        if not post_keys:
            return {}
        cols = ", ".join(POST_COLUMNS)
        sql = f"SELECT {cols} FROM features.post_features_store WHERE post_key = ANY(%s)"
        own_conn = self._pg_conn is None
        conn = self._pg_conn or connect()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, (list(post_keys),))
                rows = cur.fetchall()
        finally:
            if own_conn:
                conn.close()
        result: dict[str, dict[str, Any]] = {}
        for row in rows:
            item = dict(zip(POST_COLUMNS, row, strict=True))
            result[str(item["post_key"])] = item
        return result

    def _fetch_community_from_pg(self, community_key: str) -> dict[str, Any] | None:
        cols = ", ".join(COMMUNITY_COLUMNS)
        sql = f"SELECT {cols} FROM enriched.community_stats WHERE community_key = %s"
        own_conn = self._pg_conn is None
        conn = self._pg_conn or connect()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, (community_key,))
                row = cur.fetchone()
        finally:
            if own_conn:
                conn.close()
        if row is None:
            return None
        return dict(zip(COMMUNITY_COLUMNS, row, strict=True))

    def _cache_set(self, key: str, mapping: dict[str, Any]) -> None:
        r = self._get_redis()
        if r is None:
            return
        try:
            r.hset(key, mapping=encode_hash_mapping(mapping))
            r.expire(key, self._ttl)
        except _REDIS_TRANSIENT_ERRORS as exc:
            log.warning("Redis недоступен при записи кэша (%s), продолжаем без прогрева: %s", key, exc)

    def get_post_features(self, post_key: str) -> dict[str, Any] | None:
        """Получить признаки поста из Redis, при промахе — из PostgreSQL с прогревом кэша."""
        r = self._get_redis()
        rkey = post_redis_key(post_key)
        if r is not None:
            try:
                cached = r.hgetall(rkey)
                if cached:
                    return _decode_mapping(cached, _POST_INT_FIELDS, _POST_FLOAT_FIELDS)
            except _REDIS_TRANSIENT_ERRORS as exc:
                log.warning("Redis недоступен при чтении поста %s, фоллбэк в PostgreSQL: %s", post_key, exc)

        fetched = self._fetch_posts_from_pg([post_key]).get(post_key)
        if fetched is not None:
            self._cache_set(rkey, fetched)
            return _decode_mapping(
                encode_hash_mapping(fetched), _POST_INT_FIELDS, _POST_FLOAT_FIELDS
            )
        return None

    def get_community_features(self, community_key: str) -> dict[str, Any] | None:
        """Получить статистику сообщества из Redis или PostgreSQL."""
        r = self._get_redis()
        rkey = community_redis_key(community_key)
        if r is not None:
            try:
                cached = r.hgetall(rkey)
                if cached:
                    return _decode_mapping(cached, _COMMUNITY_INT_FIELDS, _COMMUNITY_FLOAT_FIELDS)
            except _REDIS_TRANSIENT_ERRORS as exc:
                log.warning("Redis недоступен при чтении сообщества %s, фоллбэк в PostgreSQL: %s", community_key, exc)

        fetched = self._fetch_community_from_pg(community_key)
        if fetched is not None:
            self._cache_set(rkey, fetched)
            return _decode_mapping(
                encode_hash_mapping(fetched), _COMMUNITY_INT_FIELDS, _COMMUNITY_FLOAT_FIELDS
            )
        return None

    def get_many(self, post_keys: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Пакетно получить признаки для списка post_key (Redis pipeline + PG fallback)."""
        keys = list(dict.fromkeys(post_keys))
        if not keys:
            return {}

        result: dict[str, dict[str, Any]] = {}
        missing: list[str] = []
        r = self._get_redis()
        if r is not None:
            try:
                pipe = r.pipeline(transaction=False)
                for pk in keys:
                    pipe.hgetall(post_redis_key(pk))
                responses = pipe.execute()
                for pk, cached in zip(keys, responses, strict=True):
                    if cached:
                        result[pk] = _decode_mapping(cached, _POST_INT_FIELDS, _POST_FLOAT_FIELDS)
                    else:
                        missing.append(pk)
            except _REDIS_TRANSIENT_ERRORS as exc:
                log.warning("Redis недоступен при пакетном чтении признаков, фоллбэк в PostgreSQL: %s", exc)
                missing = keys
        else:
            missing = keys

        if missing:
            fetched = self._fetch_posts_from_pg(missing)
            if fetched:
                if r is not None:
                    try:
                        pipe = r.pipeline(transaction=False)
                        for pk, row in fetched.items():
                            rkey = post_redis_key(pk)
                            pipe.hset(rkey, mapping=encode_hash_mapping(row))
                            pipe.expire(rkey, self._ttl)
                        pipe.execute()
                    except _REDIS_TRANSIENT_ERRORS as exc:
                        log.warning("Redis недоступен при прогреве кэша в get_many: %s", exc)
                for pk, row in fetched.items():
                    result[pk] = _decode_mapping(
                        encode_hash_mapping(row), _POST_INT_FIELDS, _POST_FLOAT_FIELDS
                    )
        return result


def get_post_features(
    post_key: str,
    redis_client: redis.Redis | None = None,
    pg_conn: Any | None = None,
) -> dict[str, Any] | None:
    """Получить признаки одного поста (Redis -> PostgreSQL fallback)."""
    return FeatureStoreClient(redis_client=redis_client, pg_conn=pg_conn).get_post_features(post_key)


def get_community_features(
    community_key: str,
    redis_client: redis.Redis | None = None,
    pg_conn: Any | None = None,
) -> dict[str, Any] | None:
    """Получить статистику сообщества (Redis -> PostgreSQL fallback)."""
    return FeatureStoreClient(redis_client=redis_client, pg_conn=pg_conn).get_community_features(
        community_key
    )


def get_many(
    post_keys: Sequence[str],
    redis_client: redis.Redis | None = None,
    pg_conn: Any | None = None,
) -> dict[str, dict[str, Any]]:
    """Пакетно получить признаки для набора постов (Redis -> PostgreSQL fallback)."""
    return FeatureStoreClient(redis_client=redis_client, pg_conn=pg_conn).get_many(post_keys)
