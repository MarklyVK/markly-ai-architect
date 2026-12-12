"""Асинхронный Kafka producer метрик постов (из PostgreSQL или data/samples)."""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from streaming.schemas import (
    TOPIC_POST_METRICS_DLQ,
    DLQRecord,
    PostMetricEvent,
    normalize_pool,
    partition_key,
    route_topic,
)

try:
    from aiokafka import AIOKafkaProducer
except ImportError:  # pragma: no cover - в CI/unit-окружении aiokafka может отсутствовать
    AIOKafkaProducer = None  # type: ignore[assignment,misc]

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SAMPLES_PATH = REPO_ROOT / "data" / "samples" / "features_labels_sample.csv"
BASE_SAMPLE_TS = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)

DB_SNAPSHOTS_QUERY = """
SELECT
    COALESCE(cp.post_key, s.vk_owner_id || '_' || s.vk_post_id) AS post_key,
    COALESCE(cp.community_key, p.community_vk_id::text) AS community_key,
    s.measured_at AS ts,
    COALESCE(s.views, 0) AS views,
    COALESCE(s.likes, 0) AS likes,
    COALESCE(s.reposts, 0) AS reposts,
    COALESCE(s.comments, 0) AS comments,
    COALESCE(s.source, 'vk_panel') AS source,
    COALESCE(cp.pool, 'main') AS pool,
    cp.modality AS modality
FROM raw.post_snapshots s
JOIN raw.posts p
  ON p.vk_owner_id = s.vk_owner_id AND p.vk_post_id = s.vk_post_id
LEFT JOIN cleaned.posts cp
  ON cp.vk_owner_id = s.vk_owner_id AND cp.vk_post_id = s.vk_post_id
ORDER BY s.measured_at ASC, s.id ASC
"""


def _parse_non_neg_int(raw: Any) -> int:
    if raw is None or raw == "":
        return 0
    return max(0, int(float(raw)))


def load_events_from_samples(
    path: Path = DEFAULT_SAMPLES_PATH,
    limit: int | None = None,
) -> list[PostMetricEvent]:
    """Прочитать события из CSV-выборки data/samples/features_labels_sample.csv."""
    events: list[PostMetricEvent] = []
    with Path(path).open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for idx, row in enumerate(reader):
            if limit is not None and idx >= limit:
                break
            ts_raw = row.get("ts")
            ts = datetime.fromisoformat(ts_raw) if ts_raw else BASE_SAMPLE_TS + timedelta(minutes=idx)
            events.append(
                PostMetricEvent(
                    post_key=row["post_hash"],
                    community_key=row["community_hash"],
                    ts=ts,
                    views=_parse_non_neg_int(row.get("views")),
                    likes=_parse_non_neg_int(row.get("likes")),
                    reposts=_parse_non_neg_int(row.get("reposts")),
                    comments=_parse_non_neg_int(row.get("comments")),
                    source="samples",
                    pool=normalize_pool(row.get("pool"), row.get("modality")),
                )
            )
    return events


def load_events_from_db(limit: int | None = None) -> list[PostMetricEvent]:
    """Прочитать снимки метрик из PostgreSQL (raw.post_snapshots + raw.posts / cleaned.posts)."""
    from src.utils.db import connect

    query = DB_SNAPSHOTS_QUERY
    params: tuple[Any, ...] = ()
    if limit is not None:
        query = f"{query} LIMIT %s"
        params = (limit,)

    events: list[PostMetricEvent] = []
    with connect() as conn, conn.cursor() as cur:
        cur.execute(query, params)
        for row in cur.fetchall():
            post_key, community_key, ts, views, likes, reposts, comments, source, pool, modality = (
                row
            )
            events.append(
                PostMetricEvent(
                    post_key=str(post_key),
                    community_key=str(community_key),
                    ts=ts,
                    views=max(0, int(views or 0)),
                    likes=max(0, int(likes or 0)),
                    reposts=max(0, int(reposts or 0)),
                    comments=max(0, int(comments or 0)),
                    source=str(source),
                    pool=normalize_pool(pool, modality),
                )
            )
    return events


async def send_event_with_retry(
    producer: Any,
    event: PostMetricEvent,
    *,
    max_retries: int = 3,
    base_delay: float = 0.5,
    topic_resolver: Callable[[PostMetricEvent], str] = route_topic,
) -> bool:
    """Отправить событие с экспоненциальной паузой; при исчерпании попыток — в DLQ."""
    topic = topic_resolver(event)
    key = partition_key(event)
    payload_bytes = event.model_dump_json().encode("utf-8")

    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            await producer.send_and_wait(topic, value=payload_bytes, key=key)
            return True
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt < max_retries:
                delay = base_delay * (2**attempt)
                logger.warning(
                    "Ошибка отправки event_id=%s в %s (попытка %d/%d): %s",
                    event.event_id,
                    topic,
                    attempt + 1,
                    max_retries + 1,
                    exc,
                )
                await asyncio.sleep(delay)

    dlq_record = DLQRecord(
        error=str(last_exc),
        original_topic=topic,
        payload=event.model_dump(mode="json"),
    )
    logger.error(
        "Исчерпаны попытки отправки event_id=%s, перенаправление в %s",
        event.event_id,
        TOPIC_POST_METRICS_DLQ,
    )
    await producer.send_and_wait(
        TOPIC_POST_METRICS_DLQ,
        value=dlq_record.model_dump_json().encode("utf-8"),
        key=key,
    )
    return False


async def send_batch_with_retry(
    producer: Any,
    batch: Sequence[PostMetricEvent],
    *,
    max_retries: int = 3,
    base_delay: float = 0.5,
    topic_resolver: Callable[[PostMetricEvent], str] = route_topic,
) -> tuple[int, int]:
    """Асинхронная батч-отправка пачки событий с ретраем только неудавшихся и DLQ."""
    if not batch:
        return 0, 0

    pending: list[tuple[PostMetricEvent, str, bytes, bytes]] = [
        (
            event,
            topic_resolver(event),
            event.model_dump_json().encode("utf-8"),
            partition_key(event),
        )
        for event in batch
    ]
    sent = 0
    failed_with_errors: list[tuple[tuple[PostMetricEvent, str, bytes, bytes], Exception]] = []

    for attempt in range(max_retries + 1):
        futures: list[Any] = []
        future_items: list[tuple[PostMetricEvent, str, bytes, bytes]] = []
        immediate_failures: list[tuple[tuple[PostMetricEvent, str, bytes, bytes], Exception]] = []

        for item in pending:
            _event, topic, payload_bytes, key = item
            try:
                fut = await producer.send(topic, value=payload_bytes, key=key)
            except Exception as exc:  # noqa: BLE001
                immediate_failures.append((item, exc))
            else:
                futures.append(fut)
                future_items.append(item)

        results = await asyncio.gather(*futures, return_exceptions=True) if futures else []
        failed_with_errors = list(immediate_failures)
        for item, res in zip(future_items, results, strict=True):
            if isinstance(res, Exception):
                failed_with_errors.append((item, res))
            else:
                sent += 1

        if not failed_with_errors:
            return sent, 0

        if attempt < max_retries:
            delay = base_delay * (2**attempt)
            logger.warning(
                "Ошибки батч-отправки (%d/%d событий), повтор попытки %d/%d через %.2fs",
                len(failed_with_errors),
                len(pending),
                attempt + 1,
                max_retries,
                delay,
            )
            pending = [item for item, _ in failed_with_errors]
            await asyncio.sleep(delay)

    dlq_futures: list[Any] = []
    for (event, topic, _payload_bytes, key), exc in failed_with_errors:
        dlq_record = DLQRecord(
            error=str(exc),
            original_topic=topic,
            payload=event.model_dump(mode="json"),
        )
        logger.error(
            "Исчерпаны попытки отправки event_id=%s, перенаправление в %s",
            event.event_id,
            TOPIC_POST_METRICS_DLQ,
        )
        dlq_futures.append(
            await producer.send(
                TOPIC_POST_METRICS_DLQ,
                value=dlq_record.model_dump_json().encode("utf-8"),
                key=key,
            )
        )
    if dlq_futures:
        await asyncio.gather(*dlq_futures, return_exceptions=True)
    return sent, len(failed_with_errors)


def _build_producer(bootstrap_servers: str) -> Any:
    if AIOKafkaProducer is None:
        raise RuntimeError("aiokafka не установлен; установите streaming/requirements.txt")
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
    )


async def produce_events(
    events: Sequence[PostMetricEvent],
    *,
    bootstrap_servers: str,
    batch_size: int = 100,
    max_retries: int = 3,
    base_delay: float = 0.5,
    producer_factory: Callable[[str], Any] | None = None,
    topic_resolver: Callable[[PostMetricEvent], str] = route_topic,
) -> dict[str, int]:
    """Пакетная асинхронная отправка событий в Kafka."""
    factory = producer_factory or _build_producer
    producer = factory(bootstrap_servers)
    sent = 0
    dlq = 0
    await producer.start()
    try:
        step = max(1, batch_size)
        for start in range(0, len(events), step):
            batch = events[start : start + step]
            batch_sent, batch_dlq = await send_batch_with_retry(
                producer,
                batch,
                max_retries=max_retries,
                base_delay=base_delay,
                topic_resolver=topic_resolver,
            )
            sent += batch_sent
            dlq += batch_dlq
            await producer.flush()
    finally:
        await producer.stop()
    return {"sent": sent, "dlq": dlq, "total": len(events)}


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Kafka producer метрик постов Markly")
    parser.add_argument(
        "--source",
        choices=["db", "samples"],
        default="samples",
        help="Источник данных: db (PostgreSQL) или samples (CSV)",
    )
    parser.add_argument("--limit", type=int, default=None, help="Максимум событий для отправки")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        help="Адрес брокера Kafka",
    )
    parser.add_argument("--batch-size", type=int, default=100, help="Размер пачки перед flush")
    parser.add_argument("--max-retries", type=int, default=3, help="Число повторов при сбое отправки")
    parser.add_argument("--base-delay", type=float, default=0.5, help="Базовая пауза ретрая (с)")
    parser.add_argument(
        "--samples-path",
        type=Path,
        default=DEFAULT_SAMPLES_PATH,
        help="Путь к CSV-выборке для --source samples",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    if args.source == "db":
        events = load_events_from_db(limit=args.limit)
    else:
        events = load_events_from_samples(path=args.samples_path, limit=args.limit)

    stats = asyncio.run(
        produce_events(
            events,
            bootstrap_servers=args.bootstrap_servers,
            batch_size=args.batch_size,
            max_retries=args.max_retries,
            base_delay=args.base_delay,
        )
    )
    logger.info(
        "Producer завершён: total=%d sent=%d dlq=%d",
        stats["total"],
        stats["sent"],
        stats["dlq"],
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
