"""Интеграционные тесты Kafka + PostgreSQL (запускаются при RUN_INTEGRATION_TESTS=1)."""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

if os.environ.get("RUN_INTEGRATION_TESTS") != "1":
    pytest.skip("RUN_INTEGRATION_TESTS != 1 — пропуск интеграционных тестов Kafka/PG", allow_module_level=True)

pytest.importorskip("aiokafka")
pytest.importorskip("psycopg")
pytest.importorskip("pydantic")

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


@pytest.fixture(autouse=True)
def _prepare_schema() -> None:
    with connect() as conn:
        run_sql_file(conn, REPO_ROOT / "sql" / "streaming.sql")
        conn.commit()


def test_kafka_to_pg_exactly_n_rows_and_idempotency() -> None:
    prefix = f"it_{uuid.uuid4().hex[:8]}"
    group_id = f"it-group-{uuid.uuid4().hex[:8]}"
    events = _make_events(prefix, count=6)

    # 1. Отправить N событий -> в raw.post_metrics_stream ровно N строк
    res1 = asyncio.run(produce_events(events, bootstrap_servers=BOOTSTRAP_SERVERS))
    assert res1["sent"] == 6

    asyncio.run(
        run_consumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=group_id,
            timeout_ms=2000,
            max_batches=1,
        )
    )
    assert _count_rows(prefix) == 6

    # 2. Повторная отправка тех же N событий -> всё ещё ровно N строк, без дублей
    res2 = asyncio.run(produce_events(events, bootstrap_servers=BOOTSTRAP_SERVERS))
    assert res2["sent"] == 6

    asyncio.run(
        run_consumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=group_id,
            timeout_ms=2000,
            max_batches=1,
        )
    )
    assert _count_rows(prefix) == 6


def test_consumer_restart_after_uncommitted_crash() -> None:
    prefix = f"it_crash_{uuid.uuid4().hex[:8]}"
    group_id = f"it-crash-{uuid.uuid4().hex[:8]}"
    events = _make_events(prefix, count=4)
    asyncio.run(produce_events(events, bootstrap_servers=BOOTSTRAP_SERVERS))

    # 3. Симуляция сбоя записи до commit offset -> после перезапуска данные дописаны
    stop_early = asyncio.Event()

    class FailingConn:
        def cursor(self):
            stop_early.set()
            raise RuntimeError("simulated db outage")

        def rollback(self) -> None:
            pass

        def close(self) -> None:
            pass

    asyncio.run(
        run_consumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=group_id,
            timeout_ms=2000,
            retry_delay=0.0,
            conn_factory=FailingConn,
            stop_event=stop_early,
        )
    )
    assert _count_rows(prefix) == 0

    asyncio.run(
        run_consumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=group_id,
            timeout_ms=2000,
            max_batches=1,
        )
    )
    assert _count_rows(prefix) == 4
