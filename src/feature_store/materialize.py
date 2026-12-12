"""Материализация признаков из offline PostgreSQL в online Redis (HASH, TTL 7 суток).

Ключи:
  feat:post:<post_key>           — признаки поста из features.post_features_store
  feat:community:<community_key> — статистика сообщества из enriched.community_stats
  meta                           — версия признаков и время последней материализации

Запуск:
  python -m src.feature_store.materialize --limit 1000
"""

from __future__ import annotations

import argparse
import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import redis

from src.utils.db import connect, get_env

log = logging.getLogger(__name__)

DEFAULT_TTL_SECONDS = 7 * 24 * 3600
DEFAULT_FEATURE_VERSION = "v1"
DEFAULT_BATCH_SIZE = 500

POST_COLUMNS: tuple[str, ...] = (
    "post_key",
    "community_key",
    "published_at",
    "pool",
    "modality",
    "text_len",
    "log_text_len",
    "has_link",
    "publish_hour",
    "publish_dow",
    "is_weekend",
    "is_holiday",
    "is_short_day",
    "size_bucket",
    "size_bucket_ord",
    "log_members",
    "n_attachments",
    "n_words",
    "hours_since_prev_post",
    "n_posts_prev_7d",
    "feature_version",
)

# ВНИМАНИЕ (утечка таргета): median_rho_l — медиана L/V сообщества по всему периоду;
# допустимо для онлайн-подсказки по новым постам, но является прямой утечкой таргета
# при офлайн-обучении/оценке.
COMMUNITY_COLUMNS: tuple[str, ...] = (
    "community_key",
    "stratum",
    "size_bucket",
    "members_at_selection",
    "n_posts_mature",
    "n_posts_with_views",
    "posts_per_week",
    "mean_rho_r",
    "median_rho_r",
    "mean_rho_l",
    "median_rho_l",
    "mean_rho_c",
    "median_rho_c",
    "median_r_per_l",
)


@dataclass(frozen=True)
class MaterializeStats:
    """Результат материализации в Redis."""

    post_keys: int
    community_keys: int
    total_keys: int
    elapsed_seconds: float
    feature_version: str


def post_redis_key(post_key: str) -> str:
    """Ключ Redis для признаков поста."""
    return f"feat:post:{post_key}"


def community_redis_key(community_key: str) -> str:
    """Ключ Redis для признаков сообщества."""
    return f"feat:community:{community_key}"


def encode_hash_mapping(row: dict[str, Any]) -> dict[str, str]:
    """Преобразовать словарь признаков в строковое отображение для Redis HASH."""
    encoded: dict[str, str] = {}
    for key, value in row.items():
        if value is None:
            encoded[key] = ""
        elif isinstance(value, datetime):
            encoded[key] = value.isoformat()
        else:
            encoded[key] = str(value)
    return encoded


def get_redis_client(
    redis_url: str | None = None,
    socket_connect_timeout: float = 1.5,
    socket_timeout: float = 1.5,
) -> redis.Redis:
    """Создать Redis-клиент из аргумента или REDIS_URL."""
    url = redis_url or get_env("REDIS_URL")
    if not url:
        raise RuntimeError("Не задан REDIS_URL в окружении / .env")
    return redis.Redis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=socket_connect_timeout,
        socket_timeout=socket_timeout,
    )


def _write_hashes(
    client: redis.Redis,
    items: list[tuple[str, dict[str, Any]]],
    ttl_seconds: int,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    if not items:
        return 0
    written = 0
    for start in range(0, len(items), batch_size):
        chunk = items[start : start + batch_size]
        pipe = client.pipeline(transaction=False)
        for key, payload in chunk:
            pipe.hset(key, mapping=encode_hash_mapping(payload))
            pipe.expire(key, ttl_seconds)
        pipe.execute()
        written += len(chunk)
    return written


def materialize_posts(
    conn: Any,
    client: redis.Redis,
    limit: int | None = None,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Выгрузить признаки постов из features.post_features_store в Redis."""
    cols = ", ".join(POST_COLUMNS)
    sql = f"SELECT {cols} FROM features.post_features_store ORDER BY published_at DESC"
    params: tuple[Any, ...] = ()
    if limit is not None:
        sql += " LIMIT %s"
        params = (limit,)

    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()

    items = [
        (post_redis_key(str(row[0])), dict(zip(POST_COLUMNS, row, strict=True)))
        for row in rows
    ]
    return _write_hashes(client, items, ttl_seconds=ttl_seconds, batch_size=batch_size)


def materialize_communities(
    conn: Any,
    client: redis.Redis,
    limit: int | None = None,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Выгрузить статистику сообществ из enriched.community_stats в Redis."""
    cols = ", ".join(COMMUNITY_COLUMNS)
    sql = f"SELECT {cols} FROM enriched.community_stats ORDER BY community_key"
    params: tuple[Any, ...] = ()
    if limit is not None:
        sql += " LIMIT %s"
        params = (limit,)

    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()

    items = [
        (community_redis_key(str(row[0])), dict(zip(COMMUNITY_COLUMNS, row, strict=True)))
        for row in rows
    ]
    return _write_hashes(client, items, ttl_seconds=ttl_seconds, batch_size=batch_size)


def update_meta(
    client: redis.Redis,
    feature_version: str,
    post_keys: int,
    community_keys: int,
) -> None:
    """Записать метаданные версии признаков в ключ meta."""
    client.hset(
        "meta",
        mapping={
            "feature_version": feature_version,
            "post_keys": str(post_keys),
            "community_keys": str(community_keys),
            "updated_at": datetime.now(UTC).isoformat(),
        },
    )


def materialize_all(
    conn: Any,
    client: redis.Redis,
    limit: int | None = None,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    feature_version: str = DEFAULT_FEATURE_VERSION,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> MaterializeStats:
    """Полная материализация постов, сообществ и ключа meta в Redis."""
    t0 = time.perf_counter()
    n_posts = materialize_posts(
        conn, client, limit=limit, ttl_seconds=ttl_seconds, batch_size=batch_size
    )
    n_communities = materialize_communities(
        conn, client, limit=limit, ttl_seconds=ttl_seconds, batch_size=batch_size
    )
    update_meta(client, feature_version=feature_version, post_keys=n_posts, community_keys=n_communities)
    elapsed = time.perf_counter() - t0
    total_keys = n_posts + n_communities + 1
    return MaterializeStats(
        post_keys=n_posts,
        community_keys=n_communities,
        total_keys=total_keys,
        elapsed_seconds=elapsed,
        feature_version=feature_version,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Материализация признаков из PostgreSQL в Redis"
    )
    parser.add_argument("--limit", type=int, default=None, help="Максимум записей на сущность")
    parser.add_argument("--ttl", type=int, default=DEFAULT_TTL_SECONDS, help="TTL ключей в секундах (по умолчанию 7 суток)")
    parser.add_argument("--version", default=DEFAULT_FEATURE_VERSION, help="Версия признаков в ключе meta")
    parser.add_argument("--redis-url", default=None, help="URL Redis (иначе REDIS_URL из .env)")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    client = get_redis_client(args.redis_url)
    with connect() as conn:
        stats = materialize_all(
            conn,
            client,
            limit=args.limit,
            ttl_seconds=args.ttl,
            feature_version=args.version,
        )
    log.info(
        "Materialized keys=%d (posts=%d, communities=%d, meta=1) version=%s in %.3fs",
        stats.total_keys,
        stats.post_keys,
        stats.community_keys,
        stats.feature_version,
        stats.elapsed_seconds,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
