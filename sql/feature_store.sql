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
CREATE INDEX IF NOT EXISTS ix_label_input_group ON features.label_input (pool, community_key);

CREATE OR REPLACE FUNCTION features.fn_build_label_input()
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    TRUNCATE features.label_input;
    INSERT INTO features.label_input
    SELECT post_key, community_key, pool, modality, views, likes, reposts, comments,
           is_repost, marked_as_ads, flag_dup_text, flag_outlier_views
    FROM cleaned.posts;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- Общая функция: p_kind = 'tote' (R/L, порог по L) или 'engagement' (L/V, порог по V).
CREATE OR REPLACE FUNCTION features.fn_label_by_median(
    p_kind text,
    p_min_den bigint,
    p_min_posts integer DEFAULT 10,
    p_exclude_reposts_ads boolean DEFAULT true
) RETURNS TABLE (
    post_key text,
    community_key text,
    pool text,
    num bigint,
    den bigint,
    ratio double precision,
    community_median double precision,
    n_community_posts integer,
    y smallint
) LANGUAGE sql STABLE
SET enable_nestloop = off
AS $$
    WITH base AS (
        SELECT li.post_key, li.community_key, li.pool,
               CASE p_kind WHEN 'tote' THEN li.reposts WHEN 'engagement' THEN li.likes END AS num,
               CASE p_kind WHEN 'tote' THEN li.likes WHEN 'engagement' THEN li.views END AS den
        FROM features.label_input li
        WHERE NOT (p_exclude_reposts_ads AND (li.is_repost OR li.marked_as_ads))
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
           CASE WHEN g.r - med.m > 1e-12 * abs(med.m) + 1e-15 THEN 1 ELSE 0 END::smallint
    FROM g JOIN med ON med.pool = g.pool AND med.community_key = g.community_key
$$;

-- (А) TOTE: пересчёт меток при пороге min_likes
CREATE OR REPLACE FUNCTION features.fn_label_tote(
    min_likes integer,
    min_posts integer DEFAULT 10,
    exclude_reposts_ads boolean DEFAULT true
) RETURNS TABLE (
    post_key text, community_key text, pool text, likes bigint, reposts bigint,
    ratio_rl double precision, community_median double precision,
    n_community_posts integer, y_tote smallint
) LANGUAGE sql STABLE AS $$
    SELECT f.post_key, f.community_key, f.pool, f.den, f.num, f.ratio, f.community_median,
           f.n_community_posts, f.y
    FROM features.fn_label_by_median('tote', min_likes, min_posts, exclude_reposts_ads) f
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
CREATE OR REPLACE FUNCTION features.fn_fill_labels_tote(min_likes integer, min_posts integer DEFAULT 10)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    DELETE FROM features.labels_tote t WHERE t.min_likes = fn_fill_labels_tote.min_likes;
    INSERT INTO features.labels_tote
    SELECT f.post_key, fn_fill_labels_tote.min_likes, f.community_key, f.pool, f.likes, f.reposts,
           f.ratio_rl, f.community_median, f.n_community_posts, f.y_tote
    FROM features.fn_label_tote(fn_fill_labels_tote.min_likes, fn_fill_labels_tote.min_posts) f;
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
