-- Пункт 4.2 (К2): идемпотентная миграция для потоковой записи метрик постов из Kafka.

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.post_metrics_stream (
    id            BIGSERIAL PRIMARY KEY,
    post_key      TEXT        NOT NULL,
    community_key TEXT        NOT NULL,
    ts            TIMESTAMPTZ NOT NULL,
    views         INTEGER,
    likes         INTEGER,
    reposts       INTEGER,
    comments      INTEGER,
    source        TEXT        NOT NULL,
    pool          TEXT        DEFAULT 'posts',
    event_id      TEXT        NOT NULL UNIQUE,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_raw_post_metrics_stream_community_ts
    ON raw.post_metrics_stream (community_key, ts);

CREATE INDEX IF NOT EXISTS ix_raw_post_metrics_stream_post_ts
    ON raw.post_metrics_stream (post_key, ts);
