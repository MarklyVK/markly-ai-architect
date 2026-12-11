-- Offline-хранилище признаков (пункт 4.1): метки задач (А) и (Ш) и SQL-функции
-- их пересчёта при другом пороге (они же — функции заполнения исторических данных).
-- Требует sql/schema.sql и sql/layers.sql. Идемпотентно.
--
-- Правило меток (одинаковое для обеих задач):
--   y = 1, если ratio поста СТРОГО больше медианы ratio своего сообщества внутри того же пула;
--   ничья с медианой (с точностью 1e-12 относительной) даёт y = 0.
--   Посты со знаменателем ниже порога в расчёт не входят; медиана считается после порога.
--   Группы (пул, сообщество), где после фильтров меньше p_min_posts постов, исключаются.
--   Репосты и рекламные записи исключаются (p_exclude_reposts_ads = true по умолчанию).
--   Пулы: main = text/image/video, clip = клипы отдельно.
-- (А) TOTE «мотив поделиться» (Андрей):  ratio = R / L, порог L >= min_likes (основной 10).
-- (Ш) вовлечённость (Алексей):            ratio = L / V, порог V >= min_views (основной 100);
--     посты с V IS NULL в (Ш) не попадают.

-- Повторы текста (p_dedup_mode): группа = посты одного пула и сообщества с одинаковым непустым
-- текстом (label_input.dup_key); применяется после исключения репостов/рекламы и до порога.
--   keep_all — все копии остаются (по умолчанию для (Ш));
--   max      — остаётся копия с максимальными счётчиками: V, затем L, затем самая ранняя
--              (по умолчанию для (А), решение Андрея 04.12);
--   first    — остаётся первая публикация;
--   sum      — группа = один объект: V, L, R суммируются по копиям, ключ — первой публикации,
--              n_copies — число копий.

-- Вход для меток: по строке на зрелый пост. Без текстов и признаков.
-- В интеграционных тестах эту таблицу заполняют из data/samples.
CREATE TABLE IF NOT EXISTS features.label_input (
    post_key           text    PRIMARY KEY,
    community_key      text    NOT NULL,
    pool               text    NOT NULL CHECK (pool IN ('main', 'clip')),
    modality           text    NOT NULL,
    views              bigint,
    likes              bigint,
    reposts            bigint,
    comments           bigint,
    is_repost          boolean NOT NULL DEFAULT false,
    marked_as_ads      boolean NOT NULL DEFAULT false,
    flag_dup_text      boolean NOT NULL DEFAULT false,
    flag_outlier_views boolean NOT NULL DEFAULT false
);
-- ключ повтора текста (NULL — пустой текст, повтором не считается) и время публикации
ALTER TABLE features.label_input ADD COLUMN IF NOT EXISTS dup_key text;
ALTER TABLE features.label_input ADD COLUMN IF NOT EXISTS published_at timestamptz;
CREATE INDEX IF NOT EXISTS ix_label_input_group ON features.label_input (pool, community_key);

CREATE OR REPLACE FUNCTION features.fn_build_label_input()
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    TRUNCATE features.label_input;
    INSERT INTO features.label_input
        (post_key, community_key, pool, modality, views, likes, reposts, comments,
         is_repost, marked_as_ads, flag_dup_text, flag_outlier_views, dup_key, published_at)
    SELECT post_key, community_key, pool, modality, views, likes, reposts, comments,
           is_repost, marked_as_ads, flag_dup_text, flag_outlier_views,
           CASE WHEN NOT flag_text_empty THEN text_norm_hash END, published_at
    FROM cleaned.posts;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- Старые сигнатуры (без режима повторов): тип результата изменился, нужен DROP.
DROP FUNCTION IF EXISTS features.fn_label_by_median(text, bigint, integer, boolean);
DROP FUNCTION IF EXISTS features.fn_label_tote(integer, integer, boolean);
DROP FUNCTION IF EXISTS features.fn_fill_labels_tote(integer, integer);

-- Общая функция: p_kind = 'tote' (R/L, порог по L) или 'engagement' (L/V, порог по V).
CREATE OR REPLACE FUNCTION features.fn_label_by_median(
    p_kind text,
    p_min_den bigint,
    p_min_posts integer DEFAULT 10,
    p_exclude_reposts_ads boolean DEFAULT true,
    p_dedup_mode text DEFAULT 'keep_all'
) RETURNS TABLE (
    post_key text,
    community_key text,
    pool text,
    num bigint,
    den bigint,
    ratio double precision,
    community_median double precision,
    n_community_posts integer,
    y smallint,
    n_copies integer
) LANGUAGE sql STABLE
SET enable_nestloop = off
AS $$
    WITH src AS (
        SELECT li.*,
               CASE WHEN p_dedup_mode <> 'keep_all' AND li.dup_key IS NOT NULL
                    THEN li.dup_key ELSE li.post_key END AS grp
        FROM features.label_input li
        WHERE p_dedup_mode IN ('max', 'first', 'sum', 'keep_all')
          AND NOT (p_exclude_reposts_ads AND (li.is_repost OR li.marked_as_ads))
    ), ranked AS (
        SELECT s.*,
               row_number() OVER (
                   PARTITION BY s.pool, s.community_key, s.grp
                   ORDER BY CASE WHEN p_dedup_mode = 'max' THEN s.views END DESC NULLS LAST,
                            CASE WHEN p_dedup_mode = 'max' THEN s.likes END DESC NULLS LAST,
                            s.published_at, s.post_key) AS rn,
               count(*) OVER w AS n_copies,
               (sum(s.views) OVER w)::bigint AS sum_views,
               (sum(s.likes) OVER w)::bigint AS sum_likes,
               (sum(s.reposts) OVER w)::bigint AS sum_reposts
        FROM src s
        WINDOW w AS (PARTITION BY s.pool, s.community_key, s.grp)
    ), obj AS (
        SELECT r.post_key, r.community_key, r.pool, r.n_copies,
               CASE WHEN p_dedup_mode = 'sum' THEN r.sum_views ELSE r.views END AS views,
               CASE WHEN p_dedup_mode = 'sum' THEN r.sum_likes ELSE r.likes END AS likes,
               CASE WHEN p_dedup_mode = 'sum' THEN r.sum_reposts ELSE r.reposts END AS reposts
        FROM ranked r
        WHERE r.rn = 1
    ), base AS (
        SELECT li.post_key, li.community_key, li.pool, li.n_copies,
               CASE p_kind WHEN 'tote' THEN li.reposts WHEN 'engagement' THEN li.likes END AS num,
               CASE p_kind WHEN 'tote' THEN li.likes WHEN 'engagement' THEN li.views END AS den
        FROM obj li
    ), thr AS (
        SELECT b.*, count(*) OVER (PARTITION BY b.pool, b.community_key) AS n_grp
        FROM base b
        WHERE b.num IS NOT NULL AND b.den IS NOT NULL AND b.den >= p_min_den AND b.den > 0
    ), g AS (
        SELECT t.*, t.num::float8 / t.den::float8 AS r
        FROM thr t
        WHERE t.n_grp >= p_min_posts
    ), med AS (
        SELECT g.pool, g.community_key, percentile_cont(0.5) WITHIN GROUP (ORDER BY g.r) AS m
        FROM g GROUP BY g.pool, g.community_key
    )
    SELECT g.post_key, g.community_key, g.pool, g.num, g.den, g.r, med.m, g.n_grp::integer,
           CASE WHEN g.r - med.m > 1e-12 * abs(med.m) + 1e-15 THEN 1 ELSE 0 END::smallint,
           g.n_copies::integer
    FROM g JOIN med ON med.pool = g.pool AND med.community_key = g.community_key
$$;

-- (А) TOTE: пересчёт меток при пороге min_likes
CREATE OR REPLACE FUNCTION features.fn_label_tote(
    min_likes integer,
    min_posts integer DEFAULT 10,
    exclude_reposts_ads boolean DEFAULT true,
    dedup_mode text DEFAULT 'max'
) RETURNS TABLE (
    post_key text, community_key text, pool text, likes bigint, reposts bigint,
    ratio_rl double precision, community_median double precision,
    n_community_posts integer, y_tote smallint, n_copies integer
) LANGUAGE sql STABLE AS $$
    SELECT f.post_key, f.community_key, f.pool, f.den, f.num, f.ratio, f.community_median,
           f.n_community_posts, f.y, f.n_copies
    FROM features.fn_label_by_median(
        'tote', min_likes, min_posts, exclude_reposts_ads, dedup_mode) f
$$;

-- (Ш) вовлечённость: пересчёт меток при пороге min_views
CREATE OR REPLACE FUNCTION features.fn_label_engagement(
    min_views integer,
    min_posts integer DEFAULT 10,
    exclude_reposts_ads boolean DEFAULT true
) RETURNS TABLE (
    post_key text, community_key text, pool text, views bigint, likes bigint,
    ratio_lv double precision, community_median double precision,
    n_community_posts integer, y_eng smallint
) LANGUAGE sql STABLE AS $$
    SELECT f.post_key, f.community_key, f.pool, f.den, f.num, f.ratio, f.community_median,
           f.n_community_posts, f.y
    FROM features.fn_label_by_median('engagement', min_views, min_posts, exclude_reposts_ads) f
$$;

-- Хранимые метки: по строке на (пост, порог). Основные пороги: L >= 10 и V >= 100;
-- для чувствительности (А) ETL заполняет также L >= 5 и L >= 20.
CREATE TABLE IF NOT EXISTS features.labels_tote (
    post_key          text     NOT NULL,
    min_likes         integer  NOT NULL,
    community_key     text     NOT NULL,
    pool              text     NOT NULL,
    likes             bigint   NOT NULL,
    reposts           bigint   NOT NULL,
    ratio_rl          double precision NOT NULL,
    community_median  double precision NOT NULL,
    n_community_posts integer  NOT NULL,
    y_tote            smallint NOT NULL CHECK (y_tote IN (0, 1)),
    PRIMARY KEY (post_key, min_likes)
);
ALTER TABLE features.labels_tote ADD COLUMN IF NOT EXISTS n_copies integer NOT NULL DEFAULT 1;
CREATE INDEX IF NOT EXISTS ix_labels_tote_thr ON features.labels_tote (min_likes, pool);

CREATE TABLE IF NOT EXISTS features.labels_engagement (
    post_key          text     NOT NULL,
    min_views         integer  NOT NULL,
    community_key     text     NOT NULL,
    pool              text     NOT NULL,
    views             bigint   NOT NULL,
    likes             bigint   NOT NULL,
    ratio_lv          double precision NOT NULL,
    community_median  double precision NOT NULL,
    n_community_posts integer  NOT NULL,
    y_eng             smallint NOT NULL CHECK (y_eng IN (0, 1)),
    PRIMARY KEY (post_key, min_views)
);
CREATE INDEX IF NOT EXISTS ix_labels_engagement_thr ON features.labels_engagement (min_views, pool);

-- Заполнение (перезапись) хранимых меток для одного порога. Возвращает число строк.
CREATE OR REPLACE FUNCTION features.fn_fill_labels_tote(
    min_likes integer, min_posts integer DEFAULT 10, dedup_mode text DEFAULT 'max')
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    DELETE FROM features.labels_tote t WHERE t.min_likes = fn_fill_labels_tote.min_likes;
    INSERT INTO features.labels_tote
        (post_key, min_likes, community_key, pool, likes, reposts, ratio_rl, community_median,
         n_community_posts, y_tote, n_copies)
    SELECT f.post_key, fn_fill_labels_tote.min_likes, f.community_key, f.pool, f.likes, f.reposts,
           f.ratio_rl, f.community_median, f.n_community_posts, f.y_tote, f.n_copies
    FROM features.fn_label_tote(fn_fill_labels_tote.min_likes, fn_fill_labels_tote.min_posts,
                                true, fn_fill_labels_tote.dedup_mode) f;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

CREATE OR REPLACE FUNCTION features.fn_fill_labels_engagement(min_views integer, min_posts integer DEFAULT 10)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    DELETE FROM features.labels_engagement t WHERE t.min_views = fn_fill_labels_engagement.min_views;
    INSERT INTO features.labels_engagement
    SELECT f.post_key, fn_fill_labels_engagement.min_views, f.community_key, f.pool, f.views, f.likes,
           f.ratio_lv, f.community_median, f.n_community_posts, f.y_eng
    FROM features.fn_label_engagement(fn_fill_labels_engagement.min_views,
                                      fn_fill_labels_engagement.min_posts) f;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- Обучающая выборка (offline feature store): признаки + основные метки.
CREATE OR REPLACE VIEW features.v_train_tote AS
SELECT pf.*, l.y_tote
FROM features.post_features pf
JOIN features.labels_tote l ON l.post_key = pf.post_key AND l.min_likes = 10;

CREATE OR REPLACE VIEW features.v_train_engagement AS
SELECT pf.*, l.y_eng
FROM features.post_features pf
JOIN features.labels_engagement l ON l.post_key = pf.post_key AND l.min_views = 100;

------------------------------------------------------------------------------------------
-- OFFLINE FEATURE STORE (пункт 4.1): календарь РФ и витрина features.post_features_store
------------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS features.calendar (
    date         date    PRIMARY KEY,
    is_holiday   boolean NOT NULL DEFAULT false,
    is_short_day boolean NOT NULL DEFAULT false
);
COMMENT ON TABLE features.calendar IS 'Производственный календарь РФ (выходные, праздничные и сокращённые дни)';
COMMENT ON COLUMN features.calendar.date IS 'Календарная дата (Europe/Moscow)';
COMMENT ON COLUMN features.calendar.is_holiday IS 'Выходной или праздничный нерабочий день';
COMMENT ON COLUMN features.calendar.is_short_day IS 'Предпраздничный сокращённый рабочий день';

CREATE TABLE IF NOT EXISTS features.post_features_store (
    post_key              text             PRIMARY KEY,
    community_key         text             NOT NULL,
    published_at          timestamptz      NOT NULL,
    pool                  text             NOT NULL,
    modality              text             NOT NULL,
    text_len              integer          NOT NULL,
    log_text_len          double precision NOT NULL,
    has_link              smallint         NOT NULL,
    publish_hour          smallint         NOT NULL,
    publish_dow           smallint         NOT NULL,
    is_weekend            smallint         NOT NULL,
    is_holiday            smallint         NOT NULL DEFAULT 0,
    is_short_day          smallint         NOT NULL DEFAULT 0,
    size_bucket           text             NOT NULL,
    size_bucket_ord       smallint         NOT NULL,
    log_members           double precision NOT NULL,
    n_attachments         integer          NOT NULL,
    n_words               integer          NOT NULL,
    hours_since_prev_post double precision,
    n_posts_prev_7d       integer          NOT NULL,
    feature_version       text             NOT NULL DEFAULT 'v1',
    updated_at            timestamptz      NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_post_features_store_ckey ON features.post_features_store (community_key, pool);
CREATE INDEX IF NOT EXISTS ix_post_features_store_published ON features.post_features_store (published_at);

COMMENT ON TABLE features.post_features_store IS 'Offline Feature Store постов: ключевые признаки до публикации + календарь РФ (без утечки метки)';
COMMENT ON COLUMN features.post_features_store.post_key IS 'Ключ поста формата <vk_owner_id>_<vk_post_id>';
COMMENT ON COLUMN features.post_features_store.community_key IS 'Ключ сообщества (community_vk_id::text)';
COMMENT ON COLUMN features.post_features_store.published_at IS 'Время публикации поста (UTC)';
COMMENT ON COLUMN features.post_features_store.pool IS 'Пул модели: main или clip';
COMMENT ON COLUMN features.post_features_store.modality IS 'Модальность поста: text, image, video, clip';
COMMENT ON COLUMN features.post_features_store.text_len IS 'Длина текста поста в символах';
COMMENT ON COLUMN features.post_features_store.log_text_len IS 'Логарифм длины текста ln(1 + text_len)';
COMMENT ON COLUMN features.post_features_store.has_link IS 'Наличие ссылки в тексте или вложениях (0/1)';
COMMENT ON COLUMN features.post_features_store.publish_hour IS 'Час публикации по Europe/Moscow (0..23)';
COMMENT ON COLUMN features.post_features_store.publish_dow IS 'День недели по ISO (1=пн .. 7=вс)';
COMMENT ON COLUMN features.post_features_store.is_weekend IS 'Признак календарных выходных сб/вс (0/1)';
COMMENT ON COLUMN features.post_features_store.is_holiday IS 'Признак праздничного/выходного дня по features.calendar (0/1)';
COMMENT ON COLUMN features.post_features_store.is_short_day IS 'Признак предпраздничного сокращённого дня по features.calendar (0/1)';
COMMENT ON COLUMN features.post_features_store.size_bucket IS 'Размерная группа сообщества: S, M, L, XL';
COMMENT ON COLUMN features.post_features_store.size_bucket_ord IS 'Порядковый размер сообщества (S=1, M=2, L=3, XL=4)';
COMMENT ON COLUMN features.post_features_store.log_members IS 'Натуральный логарифм числа подписчиков сообщества';
COMMENT ON COLUMN features.post_features_store.n_attachments IS 'Общее количество вложений в посте';
COMMENT ON COLUMN features.post_features_store.n_words IS 'Количество слов в тексте поста';
COMMENT ON COLUMN features.post_features_store.hours_since_prev_post IS 'Часов с предыдущей публикации сообщества';
COMMENT ON COLUMN features.post_features_store.n_posts_prev_7d IS 'Количество постов сообщества за предыдущие 7 суток';
COMMENT ON COLUMN features.post_features_store.feature_version IS 'Версия схемы признаков витрины';
COMMENT ON COLUMN features.post_features_store.updated_at IS 'Время последнего обновления строки в хранилище';

-- Идемпотентное заполнение/обновление истории признаков за период [from_ts, to_ts].
CREATE OR REPLACE FUNCTION features.backfill_post_features(
    from_ts timestamptz DEFAULT NULL,
    to_ts   timestamptz DEFAULT NULL
) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    INSERT INTO features.post_features_store (
        post_key, community_key, published_at, pool,
        modality, text_len, log_text_len, has_link,
        publish_hour, publish_dow, is_weekend, is_holiday, is_short_day,
        size_bucket, size_bucket_ord, log_members,
        n_attachments, n_words, hours_since_prev_post, n_posts_prev_7d,
        feature_version, updated_at
    )
    SELECT pf.post_key, pf.community_key, pf.published_at, pf.pool,
           pf.modality, pf.text_len, pf.log_text_len, pf.has_link,
           pf.publish_hour, pf.publish_dow, pf.is_weekend,
           COALESCE(cal.is_holiday, pf.is_weekend = 1)::int,
           COALESCE(cal.is_short_day, false)::int,
           pf.size_bucket, pf.size_bucket_ord, pf.log_members,
           pf.n_attachments, pf.n_words, pf.hours_since_prev_post, pf.n_posts_prev_7d,
           'v1', now()
    FROM features.post_features pf
    LEFT JOIN features.calendar cal
      ON cal.date = (pf.published_at AT TIME ZONE 'Europe/Moscow')::date
    WHERE (from_ts IS NULL OR pf.published_at >= from_ts)
      AND (to_ts   IS NULL OR pf.published_at <= to_ts)
    ON CONFLICT (post_key) DO UPDATE SET
        community_key         = EXCLUDED.community_key,
        published_at          = EXCLUDED.published_at,
        pool                  = EXCLUDED.pool,
        modality              = EXCLUDED.modality,
        text_len              = EXCLUDED.text_len,
        log_text_len          = EXCLUDED.log_text_len,
        has_link              = EXCLUDED.has_link,
        publish_hour          = EXCLUDED.publish_hour,
        publish_dow           = EXCLUDED.publish_dow,
        is_weekend            = EXCLUDED.is_weekend,
        is_holiday            = EXCLUDED.is_holiday,
        is_short_day          = EXCLUDED.is_short_day,
        size_bucket           = EXCLUDED.size_bucket,
        size_bucket_ord       = EXCLUDED.size_bucket_ord,
        log_members           = EXCLUDED.log_members,
        n_attachments         = EXCLUDED.n_attachments,
        n_words               = EXCLUDED.n_words,
        hours_since_prev_post = EXCLUDED.hours_since_prev_post,
        n_posts_prev_7d       = EXCLUDED.n_posts_prev_7d,
        feature_version       = EXCLUDED.feature_version,
        updated_at            = now();
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;
