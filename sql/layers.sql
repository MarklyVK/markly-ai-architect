-- Слои cleaned / features / enriched (пункт 2.2) и функции их заполнения.
-- Требует sql/schema.sql (схемы и слой raw). Идемпотентно: таблицы создаются, если их нет,
-- функции пересоздаются; каждая функция fn_build_* сначала очищает свою таблицу.
-- Порядок вызова — в src/etl_pipeline.py:
--   (Python) cleaned.post_content -> cleaned.fn_build_posts() -> cleaned.fn_build_report()
--   -> features.fn_build_post_features() -> enriched.fn_build_community_stats()
--   -> (Python) enriched.post_community_history
-- Ключи в features/enriched: post_key = '<vk_owner_id>_<vk_post_id>', community_key = community_vk_id::text.

------------------------------------------------------------------------------------------
-- CLEANED
------------------------------------------------------------------------------------------

-- Разбор содержания каждого поста raw.posts (считает Python: src/features/content.py)
CREATE TABLE IF NOT EXISTS cleaned.post_content (
    vk_owner_id      bigint  NOT NULL,
    vk_post_id       bigint  NOT NULL,
    modality         text    NOT NULL CHECK (modality IN ('clip', 'video', 'image', 'text')),
    pool             text    NOT NULL CHECK (pool IN ('main', 'clip')),
    n_attachments    integer NOT NULL,
    n_clip           integer NOT NULL,
    has_link         boolean NOT NULL,
    has_poll         boolean NOT NULL,
    has_audio        boolean NOT NULL,
    has_doc          boolean NOT NULL,
    video_duration_s double precision,
    text_len         integer NOT NULL,
    n_words          integer NOT NULL,
    n_lines          integer NOT NULL,
    n_emoji          integer NOT NULL,
    n_hashtags       integer NOT NULL,
    n_mentions       integer NOT NULL,
    n_urls           integer NOT NULL,
    n_questions      integer NOT NULL,
    n_exclamations   integer NOT NULL,
    PRIMARY KEY (vk_owner_id, vk_post_id)
);

-- Зрелые посты (итоговый замер на возрасте >= 7 сут) с итоговыми V/L/R/C и флагами качества.
-- Ничего не удаляется молча: всё сомнительное помечено колонками flag_*.
CREATE TABLE IF NOT EXISTS cleaned.posts (
    post_key            text        PRIMARY KEY,
    vk_owner_id         bigint      NOT NULL,
    vk_post_id          bigint      NOT NULL,
    community_vk_id     bigint      NOT NULL,
    community_key       text        NOT NULL,
    published_at        timestamptz NOT NULL,
    origin              text,
    text                text,          -- только локально; дальше cleaned не идёт
    text_norm_hash      text,
    modality            text        NOT NULL,
    pool                text        NOT NULL,
    n_photo             integer     NOT NULL,
    n_video             integer     NOT NULL,
    is_repost           boolean     NOT NULL,
    marked_as_ads       boolean     NOT NULL,
    is_pinned           boolean     NOT NULL,
    n_snapshots         integer     NOT NULL,
    final_age_seconds   bigint      NOT NULL,
    final_measured_at   timestamptz NOT NULL,
    final_source        text,
    views               bigint,        -- V (NULL: VK не вернул счётчик)
    likes               bigint,        -- L
    reposts             bigint,        -- R
    comments            bigint,        -- C
    log_views_z         double precision, -- z-оценка ln(V) внутри сообщества
    flag_views_null     boolean     NOT NULL, -- V IS NULL: исключается из (Ш), остаётся в (А)
    flag_metrics_null   boolean     NOT NULL, -- L, R или C IS NULL
    flag_text_empty     boolean     NOT NULL,
    flag_dup_text       boolean     NOT NULL, -- повтор текста (text_norm_hash) в сообществе, не первый
    dup_text_group_size integer     NOT NULL, -- сколько постов с тем же текстом в сообществе
    flag_outlier_views  boolean     NOT NULL, -- |log-z(V)| > 4 внутри сообщества
    flag_owner_mismatch boolean     NOT NULL  -- vk_owner_id <> -community_vk_id
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_cleaned_posts_owner_post ON cleaned.posts (vk_owner_id, vk_post_id);
CREATE INDEX IF NOT EXISTS ix_cleaned_posts_cid ON cleaned.posts (community_vk_id);
CREATE INDEX IF NOT EXISTS ix_cleaned_posts_ckey_pool ON cleaned.posts (community_key, pool);

-- Отчёт очистки: сколько постов на каждом шаге и почему отсеяно / помечено
CREATE TABLE IF NOT EXISTS cleaned.cleaning_report (
    step_order    integer PRIMARY KEY,
    step          text    NOT NULL,
    n_posts       bigint  NOT NULL,
    n_communities bigint,
    action        text    NOT NULL, -- 'итог' / 'отсеяно' / 'помечено'
    note          text
);

CREATE OR REPLACE FUNCTION cleaned.fn_build_posts(
    p_min_age_seconds integer DEFAULT 604800,
    p_outlier_z double precision DEFAULT 4
) RETURNS bigint LANGUAGE plpgsql
-- оценки строк по составному ключу занижены (1 строка), и без этого планировщик
-- выбирает вложенные циклы на сотнях тысяч строк
SET enable_nestloop = off
AS $$
DECLARE
    n bigint;
BEGIN
    TRUNCATE cleaned.posts;
    INSERT INTO cleaned.posts
    WITH last_snap AS (
        -- итоговый замер: самый старший возраст, при равенстве — самый поздний замер
        SELECT DISTINCT ON (s.vk_owner_id, s.vk_post_id)
               s.vk_owner_id, s.vk_post_id, s.age_seconds, s.measured_at, s.source,
               s.views, s.likes, s.reposts, s.comments,
               count(*) OVER (PARTITION BY s.vk_owner_id, s.vk_post_id) AS n_snapshots
        FROM raw.post_snapshots s
        ORDER BY s.vk_owner_id, s.vk_post_id, s.age_seconds DESC, s.measured_at DESC
    ), base AS (
        SELECT p.vk_owner_id, p.vk_post_id, p.community_vk_id, p.published_at, p.origin,
               p.text, p.text_norm_hash, p.n_photo, p.n_video,
               p.is_repost, p.marked_as_ads, p.is_pinned,
               ls.age_seconds, ls.measured_at, ls.source, ls.n_snapshots,
               ls.views, ls.likes, ls.reposts, ls.comments,
               pc.modality, pc.pool, pc.text_len,
               -- ключ для поиска повторов текста: только непустой текст с хешем
               CASE WHEN pc.text_len > 0 THEN p.text_norm_hash END AS dup_key,
               CASE WHEN ls.views > 0 THEN ln(ls.views) END AS log_v
        FROM raw.posts p
        JOIN last_snap ls ON ls.vk_owner_id = p.vk_owner_id AND ls.vk_post_id = p.vk_post_id
        JOIN raw.communities c ON c.community_vk_id = p.community_vk_id
        JOIN cleaned.post_content pc ON pc.vk_owner_id = p.vk_owner_id AND pc.vk_post_id = p.vk_post_id
        WHERE ls.age_seconds >= p_min_age_seconds
          AND p.deleted_at IS NULL
          AND c.excluded_at IS NULL
    ), w AS (
        SELECT b.*,
               row_number() OVER (PARTITION BY b.community_vk_id, b.dup_key
                                  ORDER BY b.published_at, b.vk_post_id) AS dup_rn,
               count(*) OVER (PARTITION BY b.community_vk_id, b.dup_key) AS dup_grp,
               (b.log_v - avg(b.log_v) OVER (PARTITION BY b.community_vk_id))
                 / nullif(stddev_samp(b.log_v) OVER (PARTITION BY b.community_vk_id), 0) AS z
        FROM base b
    )
    SELECT w.vk_owner_id || '_' || w.vk_post_id,
           w.vk_owner_id, w.vk_post_id, w.community_vk_id, w.community_vk_id::text,
           w.published_at, w.origin, w.text, w.text_norm_hash, w.modality, w.pool,
           coalesce(w.n_photo, 0), coalesce(w.n_video, 0),
           coalesce(w.is_repost, false), coalesce(w.marked_as_ads, false), coalesce(w.is_pinned, false),
           w.n_snapshots, w.age_seconds, w.measured_at, w.source,
           w.views, w.likes, w.reposts, w.comments,
           w.z,
           w.views IS NULL,
           (w.likes IS NULL OR w.reposts IS NULL OR w.comments IS NULL),
           w.text_len = 0,
           w.dup_key IS NOT NULL AND w.dup_rn > 1,
           CASE WHEN w.dup_key IS NOT NULL THEN w.dup_grp ELSE 1 END,
           coalesce(abs(w.z) > p_outlier_z, false),
           w.vk_owner_id <> -w.community_vk_id
    FROM w;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

CREATE OR REPLACE FUNCTION cleaned.fn_build_report(p_min_age_seconds integer DEFAULT 604800)
RETURNS bigint LANGUAGE plpgsql
SET enable_nestloop = off
AS $$
DECLARE
    n bigint;
BEGIN
    TRUNCATE cleaned.cleaning_report;
    INSERT INTO cleaned.cleaning_report
    WITH last_age AS (
        SELECT vk_owner_id, vk_post_id, max(age_seconds) AS age
        FROM raw.post_snapshots GROUP BY 1, 2
    ), p AS (
        SELECT r.vk_owner_id, r.vk_post_id, r.community_vk_id, r.deleted_at, la.age
        FROM raw.posts r LEFT JOIN last_age la USING (vk_owner_id, vk_post_id)
    ), c AS (SELECT * FROM cleaned.posts)
    SELECT * FROM (VALUES
        (1, 'raw.posts: все посты выгрузки',
            (SELECT count(*) FROM p), (SELECT count(DISTINCT community_vk_id) FROM p), 'итог', NULL),
        (2, 'дубли по ключу (vk_owner_id, vk_post_id)',
            (SELECT count(*) - count(DISTINCT (vk_owner_id, vk_post_id)) FROM p), NULL::bigint,
            'отсеяно', 'исключены первичным ключом raw.posts'),
        (3, 'удалённые посты (deleted_at IS NOT NULL)',
            (SELECT count(*) FROM p WHERE deleted_at IS NOT NULL), NULL, 'отсеяно', NULL),
        (4, 'нет ни одного замера счётчиков',
            (SELECT count(*) FROM p WHERE age IS NULL), NULL, 'отсеяно', NULL),
        (5, 'итоговый замер моложе 7 сут (age_seconds < 604800)',
            (SELECT count(*) FROM p WHERE age < p_min_age_seconds), NULL, 'отсеяно',
            'пост не созрел к заморозке панели'),
        (6, 'cleaned.posts: зрелые посты',
            (SELECT count(*) FROM c), (SELECT count(DISTINCT community_key) FROM c), 'итог', NULL),
        (7, 'V IS NULL (VK не вернул просмотры)',
            (SELECT count(*) FROM c WHERE flag_views_null), NULL, 'помечено',
            'исключаются из (Ш), остаются в (А)'),
        (8, 'L, R или C IS NULL',
            (SELECT count(*) FROM c WHERE flag_metrics_null), NULL, 'помечено', NULL),
        (9, 'репост чужой записи (is_repost)',
            (SELECT count(*) FROM c WHERE is_repost), NULL, 'помечено', 'исключаются из меток'),
        (10, 'рекламная запись (marked_as_ads)',
            (SELECT count(*) FROM c WHERE marked_as_ads), NULL, 'помечено', 'исключаются из меток'),
        (11, 'повтор текста в сообществе (не первый с тем же text_norm_hash)',
            (SELECT count(*) FROM c WHERE flag_dup_text), NULL, 'помечено',
            'остаются в метках; колонка для фильтра в моделях'),
        (12, 'выброс по просмотрам |log-z| > 4 внутри сообщества',
            (SELECT count(*) FROM c WHERE flag_outlier_views), NULL, 'помечено',
            'остаются в метках; колонка для фильтра в моделях'),
        (13, '  из них log-z > 4 (аномально много просмотров)',
            (SELECT count(*) FROM c WHERE log_views_z > 4), NULL, 'помечено', NULL),
        (14, '  из них log-z < -4 (аномально мало просмотров)',
            (SELECT count(*) FROM c WHERE log_views_z < -4), NULL, 'помечено', NULL),
        (15, 'пустой текст',
            (SELECT count(*) FROM c WHERE flag_text_empty), NULL, 'помечено', NULL),
        (16, 'закреплённая запись (is_pinned)',
            (SELECT count(*) FROM c WHERE is_pinned), NULL, 'помечено', 'не признак: закрепляют после публикации'),
        (17, 'vk_owner_id <> -community_vk_id',
            (SELECT count(*) FROM c WHERE flag_owner_mismatch), NULL, 'помечено', NULL)
    ) AS t(step_order, step, n_posts, n_communities, action, note);
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

------------------------------------------------------------------------------------------
-- FEATURES: признаки, известные ДО публикации. V, L, R, C сюда не входят (утечка метки).
------------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS features.post_features (
    post_key              text        PRIMARY KEY,
    community_key         text        NOT NULL,
    published_at          timestamptz NOT NULL, -- служебная: для разбиения по времени, не признак
    pool                  text        NOT NULL,
    -- модальность (категория + one-hot)
    modality              text        NOT NULL,
    mod_text              smallint    NOT NULL,
    mod_image             smallint    NOT NULL,
    mod_video             smallint    NOT NULL,
    mod_clip              smallint    NOT NULL,
    -- вложения
    n_photo               integer     NOT NULL,
    n_video               integer     NOT NULL,
    n_clip                integer     NOT NULL,
    n_attachments         integer     NOT NULL,
    has_link              smallint    NOT NULL,
    has_poll              smallint    NOT NULL,
    has_audio             smallint    NOT NULL,
    has_doc               smallint    NOT NULL,
    video_duration_s      double precision,
    -- текст (только числа)
    has_text              smallint    NOT NULL,
    text_len              integer     NOT NULL,
    log_text_len          double precision NOT NULL,
    n_words               integer     NOT NULL,
    n_lines               integer     NOT NULL,
    n_emoji               integer     NOT NULL,
    n_hashtags            integer     NOT NULL,
    n_mentions            integer     NOT NULL,
    n_urls                integer     NOT NULL,
    n_questions           integer     NOT NULL,
    n_exclamations        integer     NOT NULL,
    -- время публикации (Europe/Moscow)
    publish_hour          smallint    NOT NULL,
    publish_dow           smallint    NOT NULL, -- 1 = понедельник ... 7 = воскресенье
    is_weekend            smallint    NOT NULL,
    -- тип записи
    is_repost             smallint    NOT NULL,
    marked_as_ads         smallint    NOT NULL,
    -- сообщество
    stratum               text        NOT NULL,
    size_bucket           text        NOT NULL,
    size_bucket_ord       smallint    NOT NULL, -- S=1, M=2, L=3, XL=4
    log_members           double precision NOT NULL, -- ln(members_at_selection), замер ноября 2026
    -- ритм постинга сообщества до поста (по всем постам raw.posts)
    hours_since_prev_post double precision,       -- NULL для первого поста сообщества в выгрузке
    n_posts_prev_7d       integer     NOT NULL,   -- постов сообщества за 7 сут до поста
    has_full_7d_history   smallint    NOT NULL    -- выгрузка покрывает 7 сут до поста
);
CREATE INDEX IF NOT EXISTS ix_features_post_features_ckey ON features.post_features (community_key, pool);

CREATE OR REPLACE FUNCTION features.fn_build_post_features()
RETURNS bigint LANGUAGE plpgsql
SET enable_nestloop = off
AS $$
DECLARE
    n bigint;
BEGIN
    TRUNCATE features.post_features;
    INSERT INTO features.post_features
    WITH rhythm AS (
        SELECT vk_owner_id, vk_post_id,
               extract(epoch FROM published_at - lag(published_at) OVER w) / 3600.0 AS hours_prev,
               count(*) OVER (
                   PARTITION BY community_vk_id ORDER BY published_at
                   RANGE BETWEEN interval '7 days' PRECEDING AND interval '1 microsecond' PRECEDING
               ) AS n_prev_7d,
               published_at >= min(published_at) OVER (PARTITION BY community_vk_id)
                               + interval '7 days' AS full_7d
        FROM raw.posts
        WHERE deleted_at IS NULL
        WINDOW w AS (PARTITION BY community_vk_id ORDER BY published_at, vk_post_id)
    )
    SELECT p.post_key, p.community_key, p.published_at, p.pool,
           p.modality,
           (p.modality = 'text')::int, (p.modality = 'image')::int,
           (p.modality = 'video')::int, (p.modality = 'clip')::int,
           p.n_photo, p.n_video, pc.n_clip, pc.n_attachments,
           pc.has_link::int, pc.has_poll::int, pc.has_audio::int, pc.has_doc::int,
           pc.video_duration_s,
           (pc.text_len > 0)::int, pc.text_len, ln(1 + pc.text_len),
           pc.n_words, pc.n_lines, pc.n_emoji, pc.n_hashtags, pc.n_mentions, pc.n_urls,
           pc.n_questions, pc.n_exclamations,
           extract(hour FROM p.published_at AT TIME ZONE 'Europe/Moscow')::int,
           extract(isodow FROM p.published_at AT TIME ZONE 'Europe/Moscow')::int,
           (extract(isodow FROM p.published_at AT TIME ZONE 'Europe/Moscow') >= 6)::int,
           p.is_repost::int, p.marked_as_ads::int,
           c.stratum, c.size_bucket,
           CASE c.size_bucket WHEN 'S' THEN 1 WHEN 'M' THEN 2 WHEN 'L' THEN 3 WHEN 'XL' THEN 4 END,
           ln(c.members_at_selection),
           r.hours_prev, r.n_prev_7d, r.full_7d::int
    FROM cleaned.posts p
    JOIN cleaned.post_content pc USING (vk_owner_id, vk_post_id)
    JOIN raw.communities c ON c.community_vk_id = p.community_vk_id
    JOIN rhythm r USING (vk_owner_id, vk_post_id);
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

------------------------------------------------------------------------------------------
-- ENRICHED
------------------------------------------------------------------------------------------

-- Описательная статистика сообщества за весь период (для EDA и отчётов).
-- Использует и будущие посты, поэтому НЕ является признаком модели;
-- признаки «из прошлого» — в enriched.post_community_history.
CREATE TABLE IF NOT EXISTS enriched.community_stats (
    community_key          text PRIMARY KEY,
    stratum                text NOT NULL,
    size_bucket            text NOT NULL,
    members_at_selection   bigint NOT NULL,
    n_posts_mature         integer NOT NULL, -- зрелые, без репостов и рекламы
    n_posts_with_views     integer NOT NULL,
    first_published_at     timestamptz,
    last_published_at      timestamptz,
    posts_per_week         double precision,
    mean_rho_r             double precision, -- R/V
    median_rho_r           double precision,
    mean_rho_l             double precision, -- L/V
    median_rho_l           double precision,
    mean_rho_c             double precision, -- C/V
    median_rho_c           double precision,
    median_r_per_l         double precision  -- R/L при L >= 1
);

CREATE OR REPLACE FUNCTION enriched.fn_build_community_stats()
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    TRUNCATE enriched.community_stats;
    INSERT INTO enriched.community_stats
    WITH p AS (
        SELECT community_key, community_vk_id, published_at, views, likes, reposts, comments,
               CASE WHEN views > 0 THEN reposts::float8 / views END AS rho_r,
               CASE WHEN views > 0 THEN likes::float8 / views END AS rho_l,
               CASE WHEN views > 0 THEN comments::float8 / views END AS rho_c,
               CASE WHEN likes > 0 THEN reposts::float8 / likes END AS r_per_l
        FROM cleaned.posts
        WHERE NOT is_repost AND NOT marked_as_ads
    )
    SELECT p.community_key, c.stratum, c.size_bucket, c.members_at_selection,
           count(*), count(p.rho_l),
           min(p.published_at), max(p.published_at),
           count(*) / nullif(extract(epoch FROM max(p.published_at) - min(p.published_at)) / 604800.0, 0),
           avg(p.rho_r), percentile_cont(0.5) WITHIN GROUP (ORDER BY p.rho_r),
           avg(p.rho_l), percentile_cont(0.5) WITHIN GROUP (ORDER BY p.rho_l),
           avg(p.rho_c), percentile_cont(0.5) WITHIN GROUP (ORDER BY p.rho_c),
           percentile_cont(0.5) WITHIN GROUP (ORDER BY p.r_per_l)
    FROM p JOIN raw.communities c ON c.community_vk_id = p.community_vk_id
    GROUP BY p.community_key, c.stratum, c.size_bucket, c.members_at_selection;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- Статистики сообщества только из прошлого относительно поста (считает Python:
-- src/features/history.py). Учитываются посты сообщества, опубликованные не позже
-- published_at - 7 сут (у них уже есть итоговый замер), без репостов и рекламы.
CREATE TABLE IF NOT EXISTS enriched.post_community_history (
    post_key              text PRIMARY KEY,
    past_n_posts          integer NOT NULL,
    past_mean_rho_r       double precision,
    past_median_rho_r     double precision,
    past_mean_rho_l       double precision,
    past_median_rho_l     double precision,
    past_mean_rho_c       double precision,
    past_median_rho_c     double precision,
    past_mean_r_per_l     double precision,
    past_median_r_per_l   double precision
);
