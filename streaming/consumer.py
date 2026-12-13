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
from contextlib import suppress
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
    import psycopg
    from psycopg import errors as pg_errors
except ImportError:  # pragma: no cover - в CI/unit-окружении без psycopg
    psycopg = None  # type: ignore[assignment]
    pg_errors = None  # type: ignore[assignment]

try:
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
except ImportError:  # pragma: no cover - в CI/unit-окружении aiokafka может отсутствовать
    AIOKafkaConsumer = None  # type: ignore[assignment,misc]
    AIOKafkaProducer = None  # type: ignore[assignment,misc]

    class ConsumerRebalanceListener:  # type: ignore[no-redef]
        pass


logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[1]
STREAMING_SQL_PATH = REPO_ROOT / "sql" / "streaming.sql"
DEFAULT_TOPICS = [TOPIC_POST_METRICS, TOPIC_POST_METRICS_CLIPS]
DEFAULT_GROUP_ID = "metrics-writer"

DATA_ERRORS: tuple[type[BaseException], ...] = (
    (pg_errors.DataError, pg_errors.IntegrityError) if pg_errors is not None else ()
)
OPERATIONAL_ERRORS: tuple[type[BaseException], ...] = (
    (pg_errors.OperationalError, pg_errors.InterfaceError) if pg_errors is not None else ()
)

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


def _event_to_row(event: PostMetricEvent) -> tuple[Any, ...]:
    return (
        event.post_key,
        event.community_key,
        event.ts,
        event.views,
        event.likes,
        event.reposts,
        event.comments,
        event.source,
        event.pool,
        event.event_id,
    )


def ensure_streaming_schema(conn: Any, sql_path: Path = STREAMING_SQL_PATH) -> None:
    """Идемпотентно применить SQL-схему стриминга (raw.post_metrics_stream)."""
    if not sql_path.exists():
        logger.warning("SQL-файл схемы не найден: %s", sql_path)
        return
    sql = sql_path.read_text(encoding="utf-8")
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def write_events_tx(conn: Any, events: Sequence[PostMetricEvent]) -> int:
    """Записать пачку событий в PostgreSQL одной транзакцией с commit/rollback."""
    if not events:
        return 0
    rows = [_event_to_row(e) for e in events]
    try:
        with conn.cursor() as cur:
            cur.executemany(INSERT_SQL, rows)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(rows)


def _write_events_with_savepoint(
    conn: Any,
    items: Sequence[tuple[Any, str, PostMetricEvent]],
) -> tuple[int, list[tuple[Any, str, PostMetricEvent, Exception]]]:
    """Записать пачку в БД; при ошибке данных разобрать построчно через SAVEPOINT."""
    if not items:
        return 0, []
    try:
        written = write_events_tx(conn, [event for _, _, event in items])
    except DATA_ERRORS as batch_exc:
        logger.warning("Ошибка данных в пачке (%s), переход к построчному SAVEPOINT", batch_exc)
    else:
        return written, []

    failed: list[tuple[Any, str, PostMetricEvent, Exception]] = []
    written = 0
    try:
        with conn.cursor() as cur:
            for idx, (msg, topic, event) in enumerate(items):
                sp_name = f"sp_row_{idx}"
                cur.execute(f"SAVEPOINT {sp_name}")
                try:
                    cur.execute(INSERT_SQL, _event_to_row(event))
                except DATA_ERRORS as row_exc:
                    cur.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                    cur.execute(f"RELEASE SAVEPOINT {sp_name}")
                    failed.append((msg, topic, event, row_exc))
                except Exception:
                    conn.rollback()
                    raise
                else:
                    cur.execute(f"RELEASE SAVEPOINT {sp_name}")
                    written += 1
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return written, failed


async def process_batch(
    records_by_tp: dict[Any, list[Any]],
    conn: Any,
    consumer: Any,
    dlq_producer: Any,
) -> dict[str, int]:
    """Обработать пачку сообщений: ядовитые/битые -> DLQ, валидные -> PG, commit offset после conn.commit()."""
    valid_items: list[tuple[Any, str, PostMetricEvent]] = []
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
                valid_items.append((msg, topic, event))

    written, failed_items = _write_events_with_savepoint(conn, valid_items)
    for msg, topic, event, row_exc in failed_items:
        dlq_rec = DLQRecord(
            error=f"db error: {row_exc}",
            original_topic=topic,
            payload=event.model_dump(mode="json"),
        )
        await dlq_producer.send_and_wait(
            TOPIC_POST_METRICS_DLQ,
            value=dlq_rec.model_dump_json().encode("utf-8"),
            key=getattr(msg, "key", None),
        )
        dlq_count += 1

    offsets: dict[Any, int] = {}
    for tp, records in records_by_tp.items():
        if records:
            last_offset = getattr(records[-1], "offset", None)
            if last_offset is not None:
                offsets[tp] = last_offset + 1
    if offsets:
        await consumer.commit(offsets)
    else:
        await consumer.commit()
    return {"valid": len(valid_items), "written": written, "dlq": dlq_count}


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


def _reconnect_db(conn: Any, conn_factory: Callable[[], Any]) -> Any:
    """Безопасно закрыть старое соединение с БД, открыть новое и применить схему."""
    if conn is not None:
        with suppress(Exception):
            conn.close()
    new_conn = conn_factory()
    try:
        ensure_streaming_schema(new_conn)
    except Exception:
        with suppress(Exception):
            new_conn.close()
        raise
    return new_conn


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
    conn: Any = conn_factory()
    ensure_streaming_schema(conn)
    await consumer.start()
    await dlq_producer.start()
    try:
        while not stop.is_set():
            if max_batches is not None and totals["batches"] >= max_batches:
                break
            if conn is None or getattr(conn, "closed", False) or getattr(conn, "broken", False):
                try:
                    conn = _reconnect_db(conn, conn_factory)
                except Exception as reconn_exc:  # noqa: BLE001
                    logger.error("PostgreSQL недоступен, повтор через %.1f с: %s", retry_delay, reconn_exc)
                    conn = None
                    await asyncio.sleep(retry_delay)
                    continue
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
                for tp, records in batch.items():
                    if records:
                        consumer.seek(tp, records[0].offset)
                if (
                    isinstance(exc, OPERATIONAL_ERRORS)
                    or getattr(conn, "closed", False)
                    or getattr(conn, "broken", False)
                ):
                    try:
                        conn = _reconnect_db(conn, conn_factory)
                    except Exception as reconn_exc:  # noqa: BLE001
                        logger.error("Не удалось переподключиться к PostgreSQL: %s", reconn_exc)
                        conn = None
                await asyncio.sleep(retry_delay)
    finally:
        await consumer.stop()
        await dlq_producer.stop()
        if conn is not None:
            with suppress(Exception):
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
