"""Асинхронный Kafka consumer метрик постов с записью в PostgreSQL и DLQ."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import socket
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from streaming.schemas import (
    TOPIC_POST_METRICS,
    TOPIC_POST_METRICS_CLIPS,
    TOPIC_POST_METRICS_DLQ,
    DLQRecord,
    PostMetricEvent,
)

try:
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
except ImportError:  # pragma: no cover - в CI/unit-окружении aiokafka может отсутствовать
    AIOKafkaConsumer = None  # type: ignore[assignment,misc]
    AIOKafkaProducer = None  # type: ignore[assignment,misc]

    class ConsumerRebalanceListener:  # type: ignore[no-redef]
        pass


logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TOPICS = [TOPIC_POST_METRICS, TOPIC_POST_METRICS_CLIPS]
DEFAULT_GROUP_ID = "metrics-writer"

INSERT_SQL = """
INSERT INTO raw.post_metrics_stream (
    post_key, community_key, ts, views, likes, reposts, comments, source, pool, event_id
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


class PartitionLoggingRebalanceListener(ConsumerRebalanceListener):
    """Логирование назначенных партиций для контроля --scale consumer=3."""

    def __init__(self, instance_id: str | None = None) -> None:
        self.instance_id = instance_id or socket.gethostname()
        self.assigned_partitions: list[tuple[str, int]] = []

    def on_partitions_revoked(self, revoked: Any) -> None:
        items = sorted((tp.topic, tp.partition) for tp in (revoked or []))
        logger.info("[%s] Отозваны партиции: %s", self.instance_id, items)

    def on_partitions_assigned(self, assigned: Any) -> None:
        items = sorted((tp.topic, tp.partition) for tp in (assigned or []))
        self.assigned_partitions = items
        logger.info("[%s] Назначены партиции (%d): %s", self.instance_id, len(items), items)


def parse_record(raw_value: bytes | str | None, topic: str) -> tuple[PostMetricEvent | None, DLQRecord | None]:
    """Разобрать и провалидировать сообщение; ядовитые преобразуются в DLQRecord."""
    if raw_value is None:
        return None, DLQRecord(error="empty payload", original_topic=topic, payload=None)
    text = raw_value.decode("utf-8", errors="replace") if isinstance(raw_value, (bytes, bytearray)) else str(raw_value)
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        return None, DLQRecord(error=f"invalid json: {exc}", original_topic=topic, payload=text)
    try:
        event = PostMetricEvent.model_validate(data)
    except ValidationError as exc:
        return None, DLQRecord(error=f"validation error: {exc}", original_topic=topic, payload=data)
    return event, None


def write_events_tx(conn: Any, events: Sequence[PostMetricEvent]) -> int:
    """Записать пачку событий в PostgreSQL одной транзакцией с commit/rollback."""
    if not events:
        return 0
    rows = [
        (
            e.post_key,
            e.community_key,
            e.ts,
            e.views,
            e.likes,
            e.reposts,
            e.comments,
            e.source,
            e.pool,
            e.event_id,
        )
        for e in events
    ]
    try:
        with conn.cursor() as cur:
            cur.executemany(INSERT_SQL, rows)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(rows)


async def process_batch(
    records_by_tp: dict[Any, list[Any]],
    conn: Any,
    consumer: Any,
    dlq_producer: Any,
) -> dict[str, int]:
    """Обработать пачку сообщений: ядовитые -> DLQ, валидные -> PG, commit offset только после conn.commit()."""
    valid_events: list[PostMetricEvent] = []
    dlq_count = 0

    for tp, records in records_by_tp.items():
        topic = getattr(tp, "topic", str(tp))
        for msg in records:
            event, dlq_rec = parse_record(getattr(msg, "value", None), topic)
            if dlq_rec is not None:
                await dlq_producer.send_and_wait(
                    TOPIC_POST_METRICS_DLQ,
                    value=dlq_rec.model_dump_json().encode("utf-8"),
                    key=getattr(msg, "key", None),
                )
                dlq_count += 1
            elif event is not None:
                valid_events.append(event)

    written = write_events_tx(conn, valid_events)
    await consumer.commit()
    return {"valid": len(valid_events), "written": written, "dlq": dlq_count}


def _build_consumer(
    bootstrap_servers: str,
    topics: Sequence[str],
    group_id: str,
    listener: PartitionLoggingRebalanceListener,
) -> Any:
    if AIOKafkaConsumer is None:
        raise RuntimeError("aiokafka не установлен; установите streaming/requirements.txt")
    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    consumer.subscribe(topics=list(topics), listener=listener)
    return consumer


def _build_dlq_producer(bootstrap_servers: str) -> Any:
    if AIOKafkaProducer is None:
        raise RuntimeError("aiokafka не установлен; установите streaming/requirements.txt")
    return AIOKafkaProducer(bootstrap_servers=bootstrap_servers, acks="all")


async def run_consumer(
    *,
    bootstrap_servers: str,
    group_id: str = DEFAULT_GROUP_ID,
    topics: Sequence[str] = DEFAULT_TOPICS,
    timeout_ms: int = 1000,
    max_records: int = 200,
    retry_delay: float = 2.0,
    max_batches: int | None = None,
    conn_factory: Callable[[], Any] | None = None,
    consumer_factory: Callable[..., Any] | None = None,
    dlq_producer_factory: Callable[[str], Any] | None = None,
    stop_event: asyncio.Event | None = None,
) -> dict[str, int]:
    """Основной цикл consumer с корректным завершением по сигналу."""
    if conn_factory is None:
        from src.utils.db import connect

        conn_factory = connect

    listener = PartitionLoggingRebalanceListener()
    consumer = (consumer_factory or _build_consumer)(bootstrap_servers, topics, group_id, listener)
    dlq_producer = (dlq_producer_factory or _build_dlq_producer)(bootstrap_servers)
    stop = stop_event or asyncio.Event()

    totals = {"batches": 0, "valid": 0, "written": 0, "dlq": 0, "errors": 0}
    conn = conn_factory()
    await consumer.start()
    await dlq_producer.start()
    try:
        while not stop.is_set():
            if max_batches is not None and totals["batches"] >= max_batches:
                break
            batch = await consumer.getmany(timeout_ms=timeout_ms, max_records=max_records)
            if not batch:
                continue
            try:
                stats = await process_batch(batch, conn, consumer, dlq_producer)
                totals["batches"] += 1
                totals["valid"] += stats["valid"]
                totals["written"] += stats["written"]
                totals["dlq"] += stats["dlq"]
            except Exception as exc:  # noqa: BLE001
                totals["errors"] += 1
                logger.error("Ошибка обработки пачки (offset не зафиксирован): %s", exc)
                await asyncio.sleep(retry_delay)
    finally:
        await consumer.stop()
        await dlq_producer.stop()
        conn.close()
    return totals


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Kafka consumer метрик постов Markly")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        help="Адрес брокера Kafka",
    )
    parser.add_argument("--group-id", default=DEFAULT_GROUP_ID, help="Consumer group id")
    parser.add_argument("--timeout-ms", type=int, default=1000, help="Таймаут getmany (мс)")
    parser.add_argument("--max-records", type=int, default=200, help="Максимум сообщений в пачке")
    parser.add_argument("--retry-delay", type=float, default=2.0, help="Пауза при сбое записи в БД (с)")
    return parser.parse_args(argv)


async def _run_with_signals(args: argparse.Namespace) -> dict[str, int]:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:  # pragma: no cover
            pass
    return await run_consumer(
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        timeout_ms=args.timeout_ms,
        max_records=args.max_records,
        retry_delay=args.retry_delay,
        stop_event=stop_event,
    )


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    totals = asyncio.run(_run_with_signals(args))
    logger.info("Consumer остановлен: %s", totals)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
