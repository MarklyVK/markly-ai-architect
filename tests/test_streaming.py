"""Unit-тесты для streaming (schemas, producer, consumer)."""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import NamedTuple, Self

import pytest

pytest.importorskip("pydantic")

from pydantic import ValidationError

from streaming.consumer import (
    PartitionLoggingRebalanceListener,
    parse_record,
    process_batch,
    run_consumer,
    write_events_tx,
)
from streaming.producer import (
    DEFAULT_SAMPLES_PATH,
    load_events_from_samples,
    produce_events,
    send_batch_with_retry,
    send_event_with_retry,
)
from streaming.producer import parse_args as parse_producer_args
from streaming.schemas import (
    TOPIC_POST_METRICS,
    TOPIC_POST_METRICS_CLIPS,
    TOPIC_POST_METRICS_DLQ,
    PostMetricEvent,
    normalize_pool,
    partition_key,
    route_topic,
)


class FakeTopicPartition(NamedTuple):
    topic: str
    partition: int


class FakeProducer:
    def __init__(self, fail_times: int = 0, always_fail_topics: set[str] | None = None) -> None:
        self.started = False
        self.stopped = False
        self.flushed = 0
        self.fail_times = fail_times
        self.always_fail_topics = always_fail_topics or set()
        self.attempts = 0
        self.sent: list[tuple[str, bytes | None, bytes]] = []

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def flush(self) -> None:
        self.flushed += 1

    async def send(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        **_kwargs: object,
    ) -> asyncio.Future[SimpleNamespace]:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[SimpleNamespace] = loop.create_future()
        if topic in self.always_fail_topics:
            fut.set_exception(RuntimeError("kafka broker unavailable"))
            return fut
        if topic != TOPIC_POST_METRICS_DLQ:
            self.attempts += 1
            if self.attempts <= self.fail_times:
                fut.set_exception(RuntimeError("transient send error"))
                return fut
        payload = value if value is not None else b""
        self.sent.append((topic, key, payload))
        fut.set_result(SimpleNamespace(topic=topic, partition=0, offset=len(self.sent) - 1))
        return fut

    async def send_and_wait(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        **kwargs: object,
    ) -> SimpleNamespace:
        fut = await self.send(topic, value=value, key=key, **kwargs)
        return await fut


class FakeCursor:
    def __init__(self, conn: FakeConnection) -> None:
        self.conn = conn

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def executemany(self, sql: str, rows: list[tuple]) -> None:
        if self.conn.fail_on_execute:
            raise RuntimeError("pg write failed")
        self.conn.executed.append((sql, list(rows)))


class FakeConnection:
    def __init__(self, fail_on_execute: bool = False) -> None:
        self.fail_on_execute = fail_on_execute
        self.executed: list[tuple[str, list[tuple]]] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1
        self.conn_events_log("db_commit")

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True

    def conn_events_log(self, name: str) -> None:
        pass


class FakeConsumer:
    def __init__(self, batches: list[dict] | None = None, call_log: list[str] | None = None) -> None:
        self.batches = list(batches or [])
        self.call_log = call_log if call_log is not None else []
        self.commits = 0
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def getmany(self, timeout_ms: int = 1000, max_records: int = 200) -> dict:
        if self.batches:
            return self.batches.pop(0)
        return {}

    async def commit(self) -> None:
        self.commits += 1
        self.call_log.append("kafka_commit")


def _sample_event(pool: str = "posts", post_key: str = "-100_1") -> PostMetricEvent:
    return PostMetricEvent(
        post_key=post_key,
        community_key="100",
        ts=datetime(2026, 10, 1, 12, 0, tzinfo=UTC),
        views=100,
        likes=10,
        reposts=2,
        comments=1,
        source="vk_panel",
        pool=pool,
    )


def test_event_id_deterministic_and_schema_validation() -> None:
    ts = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
    ev = _sample_event()
    expected = hashlib.sha256(f"-100_1|{ts.isoformat()}".encode()).hexdigest()
    assert ev.event_id == expected

    ev_explicit = PostMetricEvent(
        post_key="-100_1",
        community_key="100",
        ts=datetime(2026, 10, 1, 12, 0),
        views=0,
        likes=0,
        reposts=0,
        comments=0,
        source="test",
        event_id="custom-id",
    )
    assert ev_explicit.event_id == "custom-id"
    assert ev_explicit.ts.tzinfo == UTC

    with pytest.raises(ValidationError):
        PostMetricEvent(
            post_key="-100_1",
            community_key="100",
            ts=ts,
            views=-1,
            likes=0,
            reposts=0,
            comments=0,
            source="test",
        )


def test_routing_and_partition_key() -> None:
    post_ev = _sample_event(pool="posts")
    clip_ev = _sample_event(pool="clips")
    assert route_topic(post_ev) == TOPIC_POST_METRICS
    assert route_topic(clip_ev) == TOPIC_POST_METRICS_CLIPS
    assert partition_key(post_ev) == b"100"
    assert normalize_pool("clip", None) == "clips"
    assert normalize_pool("main", "clip") == "clips"
    assert normalize_pool("main", "image") == "posts"


def test_load_events_from_samples() -> None:
    events = load_events_from_samples(path=DEFAULT_SAMPLES_PATH, limit=15)
    assert len(events) == 15
    pools = {e.pool for e in events}
    assert "posts" in pools
    assert "clips" in pools
    assert all(e.source == "samples" for e in events)
    assert all(len(e.event_id) == 64 for e in events)


def test_producer_args_and_batch_produce() -> None:
    args = parse_producer_args(["--source", "samples", "--limit", "5", "--batch-size", "2"])
    assert args.source == "samples"
    assert args.limit == 5
    assert args.batch_size == 2

    events = [_sample_event(post_key=f"-100_{i}") for i in range(3)]
    events[1] = _sample_event(pool="clips", post_key="-100_clip")
    fake = FakeProducer()
    stats = asyncio.run(
        produce_events(
            events,
            bootstrap_servers="localhost:29092",
            batch_size=2,
            producer_factory=lambda _bs: fake,
        )
    )
    assert stats == {"sent": 3, "dlq": 0, "total": 3}
    assert fake.started and fake.stopped
    assert fake.flushed == 2
    topics = [t for t, _, _ in fake.sent]
    assert topics == [TOPIC_POST_METRICS, TOPIC_POST_METRICS_CLIPS, TOPIC_POST_METRICS]


def test_producer_custom_topic_resolver() -> None:
    events = [_sample_event(post_key="-100_p"), _sample_event(pool="clips", post_key="-100_c")]
    fake = FakeProducer()

    def resolver(ev: PostMetricEvent) -> str:
        return "custom.clips" if ev.pool == "clips" else "custom.posts"

    stats = asyncio.run(
        produce_events(
            events,
            bootstrap_servers="localhost:29092",
            producer_factory=lambda _bs: fake,
            topic_resolver=resolver,
        )
    )
    assert stats == {"sent": 2, "dlq": 0, "total": 2}
    assert [t for t, _, _ in fake.sent] == ["custom.posts", "custom.clips"]


def test_producer_retries_and_dlq() -> None:
    ev = _sample_event()
    flaky = FakeProducer(fail_times=2)
    ok = asyncio.run(send_event_with_retry(flaky, ev, max_retries=2, base_delay=0.0))
    assert ok is True
    assert len(flaky.sent) == 1
    assert flaky.sent[0][0] == TOPIC_POST_METRICS

    dead = FakeProducer(always_fail_topics={TOPIC_POST_METRICS})
    ok2 = asyncio.run(send_event_with_retry(dead, ev, max_retries=1, base_delay=0.0))
    assert ok2 is False
    assert len(dead.sent) == 1
    topic, key, value = dead.sent[0]
    assert topic == TOPIC_POST_METRICS_DLQ
    assert key == b"100"
    dlq_payload = json.loads(value.decode("utf-8"))
    assert dlq_payload["original_topic"] == TOPIC_POST_METRICS
    assert "kafka broker unavailable" in dlq_payload["error"]
    assert dlq_payload["payload"]["post_key"] == "-100_1"


def test_producer_batch_partial_failure_retry_and_dlq() -> None:
    events = [
        _sample_event(post_key="-100_1"),
        _sample_event(post_key="-100_2"),
        _sample_event(post_key="-100_3"),
    ]
    flaky = FakeProducer(fail_times=1)
    sent, dlq = asyncio.run(send_batch_with_retry(flaky, events, max_retries=1, base_delay=0.0))
    assert sent == 3
    assert dlq == 0
    assert [json.loads(v.decode("utf-8"))["post_key"] for _, _, v in flaky.sent] == [
        "-100_2",
        "-100_3",
        "-100_1",
    ]

    mixed = [
        _sample_event(pool="posts", post_key="-100_ok"),
        _sample_event(pool="clips", post_key="-100_dead"),
    ]
    partial_dead = FakeProducer(always_fail_topics={TOPIC_POST_METRICS_CLIPS})
    sent2, dlq2 = asyncio.run(
        send_batch_with_retry(partial_dead, mixed, max_retries=1, base_delay=0.0)
    )
    assert sent2 == 1
    assert dlq2 == 1
    assert [t for t, _, _ in partial_dead.sent] == [
        TOPIC_POST_METRICS,
        TOPIC_POST_METRICS_DLQ,
    ]
    dlq_payload = json.loads(partial_dead.sent[1][2].decode("utf-8"))
    assert dlq_payload["original_topic"] == TOPIC_POST_METRICS_CLIPS
    assert "kafka broker unavailable" in dlq_payload["error"]
    assert dlq_payload["payload"]["post_key"] == "-100_dead"


def test_consumer_parse_record_and_poison_dlq() -> None:
    ev = _sample_event()
    parsed, dlq = parse_record(ev.model_dump_json().encode("utf-8"), TOPIC_POST_METRICS)
    assert dlq is None
    assert parsed == ev

    bad_json, dlq1 = parse_record(b"{broken json", TOPIC_POST_METRICS)
    assert bad_json is None and dlq1 is not None and "invalid json" in dlq1.error

    bad_schema, dlq2 = parse_record(b'{"post_key": "1"}', TOPIC_POST_METRICS)
    assert bad_schema is None and dlq2 is not None and "validation error" in dlq2.error

    empty_val, dlq3 = parse_record(None, TOPIC_POST_METRICS)
    assert empty_val is None and dlq3 is not None and dlq3.error == "empty payload"


def test_consumer_process_batch_commits_after_db_and_routes_poison() -> None:
    call_log: list[str] = []

    class OrderedConn(FakeConnection):
        def conn_events_log(self, name: str) -> None:
            call_log.append(name)

    conn = OrderedConn()
    consumer = FakeConsumer(call_log=call_log)
    dlq_prod = FakeProducer()
    ev = _sample_event()
    tp = FakeTopicPartition(topic=TOPIC_POST_METRICS, partition=0)
    records = {
        tp: [
            SimpleNamespace(value=ev.model_dump_json().encode("utf-8"), key=b"100"),
            SimpleNamespace(value=b"not-json", key=b"100"),
        ]
    }

    stats = asyncio.run(process_batch(records, conn, consumer, dlq_prod))
    assert stats == {"valid": 1, "written": 1, "dlq": 1}
    assert call_log == ["db_commit", "kafka_commit"]
    assert len(dlq_prod.sent) == 1
    assert dlq_prod.sent[0][0] == TOPIC_POST_METRICS_DLQ


def test_consumer_db_error_rolls_back_without_offset_commit() -> None:
    conn = FakeConnection(fail_on_execute=True)
    consumer = FakeConsumer()
    dlq_prod = FakeProducer()
    ev = _sample_event()
    tp = FakeTopicPartition(topic=TOPIC_POST_METRICS, partition=0)
    records = {tp: [SimpleNamespace(value=ev.model_dump_json().encode("utf-8"), key=b"100")]}

    with pytest.raises(RuntimeError, match="pg write failed"):
        asyncio.run(process_batch(records, conn, consumer, dlq_prod))

    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert consumer.commits == 0


def test_write_events_tx_empty_and_rebalance_listener() -> None:
    conn = FakeConnection()
    assert write_events_tx(conn, []) == 0
    assert conn.commits == 0

    listener = PartitionLoggingRebalanceListener(instance_id="consumer-1")
    listener.on_partitions_assigned([SimpleNamespace(topic=TOPIC_POST_METRICS, partition=2), FakeTopicPartition(topic=TOPIC_POST_METRICS, partition=0)])
    assert listener.assigned_partitions == [(TOPIC_POST_METRICS, 0), (TOPIC_POST_METRICS, 2)]
    listener.on_partitions_revoked([FakeTopicPartition(topic=TOPIC_POST_METRICS, partition=0)])


def test_run_consumer_retries_on_db_failure_then_succeeds() -> None:
    ev = _sample_event()
    tp = FakeTopicPartition(topic=TOPIC_POST_METRICS, partition=0)
    batch = {tp: [SimpleNamespace(value=ev.model_dump_json().encode("utf-8"), key=b"100")]}

    class FlakyOnceConn(FakeConnection):
        def __init__(self) -> None:
            super().__init__(fail_on_execute=True)
            self.calls = 0

        def cursor(self) -> FakeCursor:
            self.calls += 1
            self.fail_on_execute = self.calls == 1
            return super().cursor()

    conn = FlakyOnceConn()
    consumer = FakeConsumer(batches=[batch, batch])
    dlq_prod = FakeProducer()

    totals = asyncio.run(
        run_consumer(
            bootstrap_servers="localhost:29092",
            retry_delay=0.0,
            max_batches=1,
            conn_factory=lambda: conn,
            consumer_factory=lambda *_args: consumer,
            dlq_producer_factory=lambda _bs: dlq_prod,
        )
    )
    assert totals == {"batches": 1, "valid": 1, "written": 1, "dlq": 0, "errors": 1}
    assert conn.rollbacks == 1
    assert conn.commits == 1
    assert consumer.commits == 1
    assert conn.closed is True
