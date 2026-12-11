"""Pydantic-схемы и правила маршрутизации событий Kafka для метрик постов."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

TOPIC_POST_METRICS = "post-metrics"
TOPIC_POST_METRICS_CLIPS = "post-metrics.clips"
TOPIC_POST_METRICS_DLQ = "post-metrics.dlq"


def compute_event_id(post_key: str, ts: datetime) -> str:
    """Детерминированный event_id = sha256(f'{post_key}|{ts.isoformat()}')."""
    raw = f"{post_key}|{ts.isoformat()}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def normalize_pool(pool: str | None, modality: str | None = None) -> Literal["posts", "clips"]:
    """Привести значение pool/modality к каноническому Literal['posts', 'clips']."""
    pool_norm = (pool or "").strip().lower()
    mod_norm = (modality or "").strip().lower()
    if pool_norm in {"clip", "clips"} or mod_norm == "clip":
        return "clips"
    return "posts"


class PostMetricEvent(BaseModel):
    """Событие замера метрик поста."""

    post_key: str = Field(min_length=1)
    community_key: str = Field(min_length=1)
    ts: datetime
    views: int = Field(ge=0)
    likes: int = Field(ge=0)
    reposts: int = Field(ge=0)
    comments: int = Field(ge=0)
    source: str = Field(min_length=1)
    pool: Literal["posts", "clips"] = "posts"
    event_id: str = ""

    @field_validator("ts", mode="after")
    @classmethod
    def _ensure_tz(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value

    @field_validator("event_id", mode="before")
    @classmethod
    def _coerce_event_id(cls, value: Any) -> str:
        if value is None:
            return ""
        return str(value)

    @model_validator(mode="after")
    def _fill_event_id(self) -> PostMetricEvent:
        if not self.event_id:
            self.event_id = compute_event_id(self.post_key, self.ts)
        return self


def route_topic(event: PostMetricEvent) -> str:
    """Выбрать целевой топик Kafka для события."""
    if event.pool == "clips" or getattr(event, "modality", None) == "clip":
        return TOPIC_POST_METRICS_CLIPS
    return TOPIC_POST_METRICS


def partition_key(event: PostMetricEvent) -> bytes:
    """Ключ партиционирования: community_key гарантирует порядок внутри сообщества."""
    return event.community_key.encode("utf-8")


class DLQRecord(BaseModel):
    """Обёртка для сообщений, отправленных в post-metrics.dlq."""

    error: str
    original_topic: str
    payload: Any
    failed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
