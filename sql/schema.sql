-- Схемы raw / cleaned / features / enriched (пункт 2.2) и таблицы слоя raw.
-- Таблицы raw.* повторяют файлы финальной выгрузки VK-панели 20261114T030446Z
-- (posts.parquet, snapshots.parquet, communities.parquet, community_snapshots.parquet, media.parquet).
-- Скрипт идемпотентен: повторный запуск ничего не ломает и данные не трогает.
-- Таблицы cleaned / features / enriched создаёт sql/layers.sql.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS cleaned;
CREATE SCHEMA IF NOT EXISTS features;
CREATE SCHEMA IF NOT EXISTS enriched;

COMMENT ON SCHEMA raw IS 'Исходные данные: копия parquet-файлов выгрузки панели без изменений';
COMMENT ON SCHEMA cleaned IS 'Очищенные данные: зрелые посты, итоговые V/L/R/C, флаги качества';
COMMENT ON SCHEMA features IS 'Признаки для ML (только известные до публикации) и метки задач (А) и (Ш)';
COMMENT ON SCHEMA enriched IS 'Обогащённые данные: статистики сообществ из прошлого, эмбеддинги';

-- Сообщества панели (communities.parquet)
CREATE TABLE IF NOT EXISTS raw.communities (
    panel_id              text        NOT NULL,
    community_vk_id       bigint      NOT NULL,
    name                  text,
    screen_name           text,
    stratum               text        NOT NULL,
    size_bucket           text        NOT NULL,
    members_at_selection  bigint      NOT NULL,
    selection_seed        bigint,
    poll_interval_seconds bigint,
    next_poll_at          timestamptz,
    last_poll_at          timestamptz,
    last_seen_post_id     bigint,
    backfill_done_at      timestamptz,
    ext_backfill_done_at  timestamptz,
    excluded_at           timestamptz,
    excluded_reason       text,
    PRIMARY KEY (panel_id, community_vk_id)
);
CREATE INDEX IF NOT EXISTS ix_raw_communities_cid ON raw.communities (community_vk_id);

-- Суточные замеры подписчиков (community_snapshots.parquet)
CREATE TABLE IF NOT EXISTS raw.community_snapshots (
    panel_id        text        NOT NULL,
    community_vk_id bigint      NOT NULL,
    measured_at     timestamptz NOT NULL,
    members_count   bigint,
    is_closed       bigint,
    deactivated     text,
    PRIMARY KEY (panel_id, community_vk_id, measured_at)
);
CREATE INDEX IF NOT EXISTS ix_raw_community_snapshots_cid ON raw.community_snapshots (community_vk_id);

-- Посты (posts.parquet); attachments — JSON-строка из parquet, хранится как jsonb
CREATE TABLE IF NOT EXISTS raw.posts (
    panel_id               text        NOT NULL,
    vk_owner_id            bigint      NOT NULL,
    vk_post_id             bigint      NOT NULL,
    community_vk_id        bigint      NOT NULL,
    published_at           timestamptz NOT NULL,
    first_seen_at          timestamptz,
    origin                 text,
    post_type              text,
    is_pinned              boolean,
    marked_as_ads          boolean,
    is_repost              boolean,
    repost_source_owner_id bigint,
    repost_source_post_id  bigint,
    text                   text,
    text_norm_hash         text,
    attachments            jsonb,
    n_photo                bigint,
    n_video                bigint,
    next_target_index      bigint,
    next_due_at            timestamptz,
    missed_targets         bigint,
    deleted_at             timestamptz,
    PRIMARY KEY (vk_owner_id, vk_post_id)
);
CREATE INDEX IF NOT EXISTS ix_raw_posts_cid ON raw.posts (community_vk_id);
CREATE INDEX IF NOT EXISTS ix_raw_posts_cid_published ON raw.posts (community_vk_id, published_at);

-- Замеры счётчиков поста на разных возрастах (snapshots.parquet)
CREATE TABLE IF NOT EXISTS raw.post_snapshots (
    id           bigint      PRIMARY KEY,
    panel_id     text        NOT NULL,
    vk_owner_id  bigint      NOT NULL,
    vk_post_id   bigint      NOT NULL,
    measured_at  timestamptz NOT NULL,
    age_seconds  bigint      NOT NULL,
    target_age_h bigint,
    views        bigint,
    likes        bigint,
    reposts      bigint,
    comments     bigint,
    source       text
);
CREATE INDEX IF NOT EXISTS ix_raw_post_snapshots_post
    ON raw.post_snapshots (vk_owner_id, vk_post_id, age_seconds DESC, measured_at DESC);

-- Медиа постов (media.parquet): ссылки на файлы, в признаки не идут
CREATE TABLE IF NOT EXISTS raw.media (
    panel_id      text   NOT NULL,
    vk_owner_id   bigint NOT NULL,
    vk_post_id    bigint NOT NULL,
    position      bigint NOT NULL,
    kind          text   NOT NULL,
    url           text,
    priority      bigint,
    status        text,
    http_status   bigint,
    phash         text,
    sha256        text,
    width         bigint,
    height        bigint,
    downloaded_at timestamptz,
    PRIMARY KEY (vk_owner_id, vk_post_id, position, kind)
);

-- Журнал загрузок: какой файл, его sha256 и сколько строк легло
CREATE TABLE IF NOT EXISTS raw.load_log (
    id          bigserial   PRIMARY KEY,
    table_name  text        NOT NULL,
    source_file text        NOT NULL,
    file_sha256 text        NOT NULL,
    rows_file   bigint      NOT NULL,
    rows_loaded bigint      NOT NULL,
    loaded_at   timestamptz NOT NULL DEFAULT now()
);
