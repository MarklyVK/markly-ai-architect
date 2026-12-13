"""Интеграционные тесты Kafka + PostgreSQL (запускаются при RUN_INTEGRATION_TESTS=1)."""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self

import pytest

if os.environ.get("RUN_INTEGRATION_TESTS") != "1":
    pytest.skip("RUN_INTEGRATION_TESTS != 1 — пропуск интеграционных тестов Kafka/PG", allow_module_level=True)

pytest.importorskip("aiokafka")
pytest.importorskip("psycopg")
pytest.importorskip("pydantic")

from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from src.utils.db import connect, run_sql_file
from streaming.consumer import run_consumer
from streaming.producer import produce_events
from streaming.schemas import PostMetricEvent

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")


def _make_events(prefix: str, count: int = 5) -> list[PostMetricEvent]:
    base = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    return [
        PostMetricEvent(
            post_key=f"{prefix}_{i}",
            community_key=f"comm_{i % 2}",
            ts=base + timedelta(seconds=i),
            views=100 + i,
            likes=10 + i,
            reposts=i,
            comments=i,
            source="integration_test",
            pool="clips" if i % 2 else "posts",
        )
        for i in range(count)
    ]


def _count_rows(prefix: str) -> int:
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM raw.post_metrics_stream WHERE post_key LIKE %s",
            (f"{prefix}_%",),
        )
        return int(cur.fetchone()[0])


async def _create_topics(
    topics: Sequence[str],
    *,
    num_partitions: int = 2,
    replication_factor: int = 1,
) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    await admin.start()
    try:
        new_topics = [
            NewTopic(
                name=name,
                num_partitions=num_partitions,
                replication_factor=replication_factor,
            )
            for name in topics
        ]
        await admin.create_topics(new_topics=new_topics, validate_only=False)
    finally:
        await admin.close()


async def _delete_topics(topics: Sequence[str]) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    await admin.start()
    try:
        await admin.delete_topics(list(topics))
    except Exception as exc:  # noqa: BLE001
        logging.getLogger(__name__).warning("Не удалось удалить временные топики %s: %s", topics, exc)
    finally:
        await admin.close()


@contextmanager
def _isolated_topics() -> Iterator[tuple[str, str, Callable[[PostMetricEvent], str]]]:
    run_id = uuid.uuid4().hex[:8]
    posts_topic = f"post-metrics.it-{run_id}"
    clips_topic = f"post-metrics.clips.it-{run_id}"

    def _resolve(event: PostMetricEvent) -> str:
        return clips_topic if event.pool == "clips" else posts_topic

    asyncio.run(_create_topics((posts_topic, clips_topic)))
    try:
        yield posts_topic, clips_topic, _resolve
    finally:
        asyncio.run(_delete_topics((posts_topic, clips_topic)))


async def _consume_until(
    *,
    topics: tuple[str, str],
    group_id: str,
    predicate: Callable[[], bool],
    timeout_s: float = 15.0,
    conn_factory: Callable[[], Any] | None = None,
) -> dict[str, int]:
    stop_event = asyncio.Event()
    task = asyncio.create_task(
        run_consumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=group_id,
            topics=topics,
            timeout_ms=500,
            conn_factory=conn_factory,
            stop_event=stop_event,
        )
    )
    deadline = asyncio.get_running_loop().time() + timeout_s
    try:
        while not predicate():
            if task.done():
                break
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(f"Consumer не дождался ожидаемого состояния за {timeout_s}s")
            await asyncio.sleep(0.1)
    finally:
        stop_event.set()
    return await task


@pytest.fixture(autouse=True)
def _prepare_schema() -> None:
    with connect() as conn:
        run_sql_file(conn, REPO_ROOT / "sql" / "streaming.sql")
        conn.commit()


def test_kafka_to_pg_exactly_n_rows_and_idempotency() -> None:
    prefix = f"it_{uuid.uuid4().hex[:8]}"
    group_id = f"it-group-{uuid.uuid4().hex[:8]}"
    events = _make_events(prefix, count=6)

    with _isolated_topics() as (posts_topic, clips_topic, resolve_topic):
        # 1. Отправить N событий -> в raw.post_metrics_stream ровно N строк
        res1 = asyncio.run(
            produce_events(
                events,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                topic_resolver=resolve_topic,
            )
        )
        assert res1["sent"] == 6

        asyncio.run(
            _consume_until(
                topics=(posts_topic, clips_topic),
                group_id=group_id,
                predicate=lambda: _count_rows(prefix) >= 6,
            )
        )
        assert _count_rows(prefix) == 6

        # 2. Повторная отправка тех же N событий -> всё ещё ровно N строк, без дублей
        res2 = asyncio.run(
            produce_events(
                events,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                topic_resolver=resolve_topic,
            )
        )
        assert res2["sent"] == 6

        processed = 0

        class _CountingCursor:
            def __init__(self, inner: Any) -> None:
                self._inner = inner

            def __enter__(self) -> Self:
                self._inner.__enter__()
                return self

            def __exit__(self, *args: object) -> None:
                self._inner.__exit__(*args)

            def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
                return self._inner.execute(sql, *args, **kwargs)

            def executemany(self, sql: str, rows: Sequence[tuple[Any, ...]]) -> None:
                nonlocal processed
                self._inner.executemany(sql, rows)
                processed += len(rows)

        class _CountingConn:
            def __init__(self, inner: Any) -> None:
                self._inner = inner

            def cursor(self) -> _CountingCursor:
                return _CountingCursor(self._inner.cursor())

            def commit(self) -> None:
                self._inner.commit()

            def rollback(self) -> None:
                self._inner.rollback()

            def close(self) -> None:
                self._inner.close()

        asyncio.run(
            _consume_until(
                topics=(posts_topic, clips_topic),
                group_id=group_id,
                predicate=lambda: processed >= 6,
                conn_factory=lambda: _CountingConn(connect()),
            )
        )
        assert _count_rows(prefix) == 6


def test_consumer_restart_after_uncommitted_crash() -> None:
    prefix = f"it_crash_{uuid.uuid4().hex[:8]}"
    group_id = f"it-crash-{uuid.uuid4().hex[:8]}"
    events = _make_events(prefix, count=4)

    with _isolated_topics() as (posts_topic, clips_topic, resolve_topic):
        asyncio.run(
            produce_events(
                events,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                topic_resolver=resolve_topic,
            )
        )

        # 3. Симуляция сбоя записи до commit offset -> после перезапуска данные дописаны
        stop_early = asyncio.Event()

        class _NoopCursor:
            def __enter__(self) -> Self:
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def execute(self, sql: str, *args: Any, **kwargs: Any) -> None:
                pass

        class FailingConn:
            def __init__(self) -> None:
                self._cursor_calls = 0

            def cursor(self) -> Any:
                self._cursor_calls += 1
                if self._cursor_calls == 1:
                    return _NoopCursor()
                stop_early.set()
                raise RuntimeError("simulated db outage")

            def commit(self) -> None:
                pass

            def rollback(self) -> None:
                pass

            def close(self) -> None:
                pass

        asyncio.run(
            run_consumer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id=group_id,
                topics=(posts_topic, clips_topic),
                timeout_ms=2000,
                retry_delay=0.0,
                conn_factory=FailingConn,
                stop_event=stop_early,
            )
        )
        assert _count_rows(prefix) == 0

        asyncio.run(
            _consume_until(
                topics=(posts_topic, clips_topic),
                group_id=group_id,
                predicate=lambda: _count_rows(prefix) >= 4,
            )
        )
        assert _count_rows(prefix) == 4
