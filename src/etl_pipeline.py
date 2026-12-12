"""ETL: raw -> cleaned -> features -> enriched (пункты 2.2 и 4.1).

Шаги:
  1. sql/schema.sql, sql/layers.sql, sql/feature_store.sql — таблицы и функции;
  2. cleaned.post_content — разбор вложений и текста каждого поста (Python);
  3. cleaned.posts — зрелые посты, итоговые V/L/R/C, флаги; cleaned.cleaning_report;
  4. features.post_features — признаки, известные до публикации;
  5. features.label_input, features.labels_tote (L >= 5, 10, 20), features.labels_engagement (V >= 100);
  6. enriched.community_stats и enriched.post_community_history (только прошлое).

Запуск из корня репозитория (слой raw уже загружен: python -m src.data.load_raw):
    python -m src.etl_pipeline
"""

from __future__ import annotations

import argparse
import logging
import math
import time
from collections.abc import Iterable, Sequence

import pandas as pd
import psycopg
from psycopg import sql

from src.features.content import post_content_row
from src.features.history import OUT_COLUMNS as HISTORY_COLUMNS
from src.features.history import community_history
from src.utils.db import SQL_DIR, connect, run_sql_file

log = logging.getLogger("etl")

SQL_FILES = ("schema.sql", "layers.sql", "feature_store.sql")
CONTENT_COLUMNS = [
    "vk_owner_id", "vk_post_id", "modality", "pool", "n_attachments", "n_clip",
    "has_link", "has_poll", "has_audio", "has_doc", "video_duration_s",
    "text_len", "n_words", "n_lines", "n_emoji", "n_hashtags", "n_mentions",
    "n_urls", "n_questions", "n_exclamations",
]
TOTE_THRESHOLDS = (5, 10, 20)  # основной порог 10, остальные — чувствительность
ENGAGEMENT_THRESHOLDS = (100,)
MIN_POSTS = 10


def _none_if_nan(v: object) -> object:
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if v is pd.NA or v is pd.NaT:
        return None
    return v


def copy_rows(
    conn: psycopg.Connection, table: str, columns: Sequence[str], rows: Iterable[Sequence]
) -> int:
    """TRUNCATE + COPY строк в таблицу schema.table. Возвращает число записанных строк."""
    schema, name = table.split(".")
    ident = sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(name))
    n = 0
    with conn.cursor() as cur:
        cur.execute(sql.SQL("TRUNCATE {}").format(ident))
        stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(
            ident, sql.SQL(", ").join(map(sql.Identifier, columns))
        )
        with cur.copy(stmt) as copy:
            for row in rows:
                copy.write_row([_none_if_nan(v) for v in row])
                n += 1
    return n


def create_objects(conn: psycopg.Connection) -> None:
    for name in SQL_FILES:
        run_sql_file(conn, SQL_DIR / name)
    conn.commit()


def build_post_content(conn: psycopg.Connection, batch: int = 10_000) -> int:
    """Разобрать вложения и текст каждого поста raw.posts в cleaned.post_content."""
    out: list[list] = []
    with conn.cursor(name="raw_posts_content") as cur:
        cur.itersize = batch
        cur.execute(
            "SELECT vk_owner_id, vk_post_id, text, attachments::text, n_photo, n_video FROM raw.posts"
        )
        for owner, post, text, atts, n_photo, n_video in cur:
            row = post_content_row(text, atts, n_photo, n_video)
            out.append([owner, post] + [row[c] for c in CONTENT_COLUMNS[2:]])
    n = copy_rows(conn, "cleaned.post_content", CONTENT_COLUMNS, out)
    conn.commit()
    return n


def call(conn: psycopg.Connection, func: str, *args: object) -> int:
    """Вызвать SQL-функцию fn_*(...) и вернуть её результат (число строк)."""
    placeholders = ", ".join(["%s"] * len(args))
    with conn.cursor() as cur:
        cur.execute(f"SELECT {func}({placeholders})", args)
        result = cur.fetchone()[0]
    conn.commit()
    return result


def build_history(conn: psycopg.Connection) -> int:
    """Статистики сообщества из прошлого для каждого поста -> enriched.post_community_history."""
    posts = read_df(
        conn,
        "SELECT post_key, community_key, published_at, views, likes, reposts, comments, "
        "NOT (is_repost OR marked_as_ads) AS eligible FROM cleaned.posts",
    )
    hist = community_history(posts)
    n = copy_rows(
        conn,
        "enriched.post_community_history",
        HISTORY_COLUMNS,
        hist[HISTORY_COLUMNS].itertuples(index=False, name=None),
    )
    conn.commit()
    return n


def read_df(conn: psycopg.Connection, query: str, params: Sequence | None = None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(query, params)
        cols = [d.name for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def run(
    conn: psycopg.Connection,
    with_history: bool = True,
    stage: str = "all",
) -> dict[str, int]:
    """Прогон ETL (stage='all' или 'features'). Возвращает число строк по шагам."""
    counts: dict[str, int] = {}
    if stage == "features":
        steps: list[tuple[str, object]] = [
            ("objects", lambda: create_objects(conn) or 0),
            ("features.post_features", lambda: call(conn, "features.fn_build_post_features")),
            ("features.post_features_store", lambda: call(conn, "features.backfill_post_features", None, None)),
            ("features.label_input", lambda: call(conn, "features.fn_build_label_input")),
        ]
    else:
        steps = [
            ("objects", lambda: create_objects(conn) or 0),
            ("cleaned.post_content", lambda: build_post_content(conn)),
            ("cleaned.posts", lambda: call(conn, "cleaned.fn_build_posts")),
            ("cleaned.cleaning_report", lambda: call(conn, "cleaned.fn_build_report")),
            ("features.post_features", lambda: call(conn, "features.fn_build_post_features")),
            ("features.post_features_store", lambda: call(conn, "features.backfill_post_features", None, None)),
            ("features.label_input", lambda: call(conn, "features.fn_build_label_input")),
        ]
    for thr in TOTE_THRESHOLDS:
        steps.append(
            (f"features.labels_tote[L>={thr}]",
             lambda thr=thr: call(conn, "features.fn_fill_labels_tote", thr, MIN_POSTS))
        )
    for thr in ENGAGEMENT_THRESHOLDS:
        steps.append(
            (f"features.labels_engagement[V>={thr}]",
             lambda thr=thr: call(conn, "features.fn_fill_labels_engagement", thr, MIN_POSTS))
        )
    if stage == "all":
        steps.append(("enriched.community_stats", lambda: call(conn, "enriched.fn_build_community_stats")))
        if with_history:
            steps.append(("enriched.post_community_history", lambda: build_history(conn)))

    for name, fn in steps:
        t0 = time.perf_counter()
        counts[name] = fn()
        log.info("%-40s %10s строк  %.1f с", name, counts[name], time.perf_counter() - t0)
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ETL raw -> cleaned -> features -> enriched")
    parser.add_argument("--no-history", action="store_true", help="не считать enriched-историю")
    parser.add_argument(
        "--stage",
        choices=("all", "features"),
        default="all",
        help="какую стадию выполнять: all (полный ETL) или features (витрина признаков и метки)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    with connect() as conn:
        run(conn, with_history=not args.no_history, stage=args.stage)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
