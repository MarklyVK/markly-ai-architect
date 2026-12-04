"""Контрольная сверка слоя данных с инвентарём (шаг 0) и отчёт по слоям.

Печатает markdown и (с --out) пишет его в файл. В отчёте только агрегаты:
ни текстов, ни id. Ожидаемые числа — из отчёта инвентаризации данных (шаг 0, 2026-12-04).

    python -m src.data.control_report --out docs/reports/data_layer_control.md
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import psycopg

from src.etl_pipeline import read_df
from src.features.labels import label_engagement, label_tote
from src.utils.db import connect

TOLERANCE = 0.005  # расхождение > 0,5 % объясняем, не подгоняем


@dataclass
class Check:
    name: str
    kind: str  # 'tote' | 'engagement'
    threshold: int
    pool: str  # 'main' | 'clip' | 'all'
    min_posts: int
    exclude: bool
    exp_posts: int | None
    exp_comms: int | None
    exp_share: float | None  # доля y=1, %


CHECKS = [
    Check("(А) main, L>=10, все посты, все сообщества", "tote", 10, "main", 1, False,
          49_113, 268, 49.13),
    Check("(А) main, L>=10, без репостов/рекламы, >=10 постов (ОСНОВНОЙ)", "tote", 10, "main",
          10, True, 48_641, 230, 49.16),
    Check("(А) main, L>=5, все посты, все сообщества", "tote", 5, "main", 1, False,
          66_158, 286, 48.39),
    Check("(А) main, L>=20, все посты, все сообщества", "tote", 20, "main", 1, False,
          34_418, 249, 49.32),
    Check("(А) main+clip, L>=10, все посты, все сообщества", "tote", 10, "all", 1, False,
          64_828, 285, None),
    Check("(А) clip, L>=10, без репостов/рекламы, >=10 постов", "tote", 10, "clip", 10, True,
          None, None, None),
    Check("(Ш) main, V>=100, все посты, все сообщества", "engagement", 100, "main", 1, False,
          106_865, 303, 49.19),
    Check("(Ш) main, V>=100, без репостов/рекламы, >=10 постов (ОСНОВНОЙ)", "engagement", 100,
          "main", 10, True, 105_370, 282, 49.21),
    Check("(Ш) main, V>0, все посты, все сообщества", "engagement", 1, "main", 1, False,
          113_260, 305, 48.05),
    Check("(Ш) main+clip, V>=100, все посты, все сообщества", "engagement", 100, "all", 1, False,
          125_752, 305, 49.35),
    Check("(Ш) clip, V>=100, без репостов/рекламы, >=10 постов", "engagement", 100, "clip", 10,
          True, None, None, None),
]


def _fmt(n: float | None, digits: int = 0) -> str:
    if n is None:
        return "—"
    if digits:
        return f"{n:,.{digits}f}".replace(",", " ").replace(".", ",")
    return f"{int(n):,}".replace(",", " ")


def _diff(actual: float, expected: float | None) -> str:
    if expected in (None, 0):
        return "—"
    d = (actual - expected) / expected
    mark = "OK" if abs(d) <= TOLERANCE else "**> 0,5 %**"
    return f"{d * 100:+.2f} % {mark}".replace(".", ",")


def run_check(conn: psycopg.Connection, c: Check) -> dict:
    """Метки через SQL-функцию; для пула 'all' — один пул на все модальности (через label_input)."""
    fn = "features.fn_label_by_median"
    if c.pool == "all":
        # все модальности одним пулом: считаем медиану по сообществу без деления на пулы
        q = """
            WITH x AS (
              SELECT li.community_key,
                     CASE %(k)s WHEN 'tote' THEN li.reposts ELSE li.likes END AS num,
                     CASE %(k)s WHEN 'tote' THEN li.likes ELSE li.views END AS den
              FROM features.label_input li
              WHERE NOT (%(ex)s AND (li.is_repost OR li.marked_as_ads))
            ), f AS (SELECT *, num::float8/den AS r FROM x WHERE den >= %(t)s AND den > 0
                     AND num IS NOT NULL),
            m AS (SELECT community_key, percentile_cont(0.5) WITHIN GROUP (ORDER BY r) AS med
                  FROM f GROUP BY 1)
            SELECT count(*) AS n, count(DISTINCT f.community_key) AS g,
                   avg((f.r - m.med > 1e-12*abs(m.med) + 1e-15)::int) AS share
            FROM f JOIN m USING (community_key)
        """
        params = {"k": c.kind, "ex": c.exclude, "t": c.threshold}
    else:
        q = f"""
            SELECT count(*) AS n, count(DISTINCT community_key) AS g, avg(y) AS share
            FROM {fn}(%(k)s, %(t)s, %(mp)s, %(ex)s) WHERE pool = %(pool)s
        """
        params = {"k": c.kind, "t": c.threshold, "mp": c.min_posts, "ex": c.exclude,
                  "pool": c.pool}
    with conn.cursor() as cur:
        cur.execute(q, params)
        n, g, share = cur.fetchone()
    return {"n": n, "g": g, "share": float(share) * 100 if share is not None else None}


def python_vs_sql(conn: psycopg.Connection) -> list[tuple[str, int, int]]:
    """Сверить метки SQL (хранимые) и эталонной Python-реализации на полных данных."""
    li = read_df(conn, "SELECT * FROM features.label_input")
    out = []
    for kind, thr, table, ycol, key in (
        ("tote", 10, "features.labels_tote", "y_tote", "min_likes"),
        ("engagement", 100, "features.labels_engagement", "y_eng", "min_views"),
    ):
        ref = label_tote(li, thr) if kind == "tote" else label_engagement(li, thr)
        sql_df = read_df(conn, f"SELECT post_key, {ycol} FROM {table} WHERE {key} = %s", (thr,))
        merged = ref[["post_key", "y"]].merge(sql_df, on="post_key", how="outer", indicator=True)
        both = merged[merged["_merge"] == "both"]
        mismatched = int((both["y"] != both[ycol]).sum()) + int((merged["_merge"] != "both").sum())
        out.append((f"{kind}, порог {thr}", len(merged), mismatched))
    return out


def build_report(conn: psycopg.Connection) -> str:
    lines: list[str] = ["# Контрольная сверка слоя данных", ""]
    lines += ["Генерируется `python -m src.data.control_report`. Только агрегаты.", ""]

    lines += ["## Строки по слоям", "", "| Таблица | Строк |", "|---|---:|"]
    tables = read_df(conn, """
        SELECT table_schema || '.' || table_name AS t FROM information_schema.tables
        WHERE table_schema IN ('raw','cleaned','features','enriched') AND table_type = 'BASE TABLE'
        ORDER BY 1""")["t"].tolist()
    with conn.cursor() as cur:
        for t in tables:
            cur.execute(f"SELECT count(*) FROM {t}")
            lines.append(f"| `{t}` | {_fmt(cur.fetchone()[0])} |")

    lines += ["", "## Очистка (cleaned.cleaning_report)", "",
              "| # | Шаг | Постов | Сообществ | Действие | Примечание |", "|---:|---|---:|---:|---|---|"]
    rep = read_df(conn, "SELECT * FROM cleaned.cleaning_report ORDER BY step_order")
    for r in rep.itertuples(index=False):
        g = "" if pd.isna(r.n_communities) else _fmt(r.n_communities)
        note = "" if pd.isna(r.note) else r.note
        lines.append(f"| {r.step_order} | {r.step} | {_fmt(r.n_posts)} | {g} | {r.action} | {note} |")

    lines += ["", "## Модальности", "", "| Модальность | Все посты | Зрелые | Сообществ (зрелые) |",
              "|---|---:|---:|---:|"]
    mod = read_df(conn, """
        SELECT pc.modality, count(*) AS n_all, count(p.post_key) AS n_mature,
               count(DISTINCT p.community_key) AS g
        FROM cleaned.post_content pc
        LEFT JOIN cleaned.posts p ON p.vk_owner_id = pc.vk_owner_id AND p.vk_post_id = pc.vk_post_id
        GROUP BY 1 ORDER BY array_position(ARRAY['text','image','video','clip'], pc.modality)""")
    for r in mod.itertuples(index=False):
        lines.append(f"| {r.modality} | {_fmt(r.n_all)} | {_fmt(r.n_mature)} | {_fmt(r.g)} |")

    lines += ["", "## Метки: сверка с инвентарём", "",
              "| Срез | Постов | ожид. | Δ | Сообществ | ожид. | Δ | y=1, % | ожид. |",
              "|---|---:|---:|---|---:|---:|---|---:|---:|"]
    for c in CHECKS:
        r = run_check(conn, c)
        lines.append(
            f"| {c.name} | {_fmt(r['n'])} | {_fmt(c.exp_posts)} | {_diff(r['n'], c.exp_posts)} "
            f"| {_fmt(r['g'])} | {_fmt(c.exp_comms)} | {_diff(r['g'], c.exp_comms)} "
            f"| {_fmt(r['share'], 2)} | {_fmt(c.exp_share, 2)} |"
        )

    lines += ["", "## Хранимые метки: баланс классов", "",
              "| Таблица | Порог | Пул | Постов | Сообществ | y=1 | y=0 | y=1, % |",
              "|---|---:|---|---:|---:|---:|---:|---:|"]
    bal = read_df(conn, """
        SELECT 'labels_tote' AS t, min_likes AS thr, pool, count(*) AS n,
               count(DISTINCT community_key) AS g, sum(y_tote) AS y1
        FROM features.labels_tote GROUP BY 1,2,3
        UNION ALL
        SELECT 'labels_engagement', min_views, pool, count(*), count(DISTINCT community_key), sum(y_eng)
        FROM features.labels_engagement GROUP BY 1,2,3
        ORDER BY 1 DESC, 2, 3 DESC""")
    for r in bal.itertuples(index=False):
        lines.append(
            f"| `{r.t}` | {r.thr} | {r.pool} | {_fmt(r.n)} | {_fmt(r.g)} | {_fmt(r.y1)} "
            f"| {_fmt(r.n - r.y1)} | {_fmt(100 * r.y1 / r.n, 2)} |"
        )

    lines += ["", "## SQL против эталонной Python-реализации (src/features/labels.py)", "",
              "| Метки | Постов (объединение) | Расхождений |", "|---|---:|---:|"]
    for name, n, bad in python_vs_sql(conn):
        lines.append(f"| {name} | {_fmt(n)} | {bad} |")
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Контрольная сверка слоя данных")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)
    with connect() as conn:
        text = build_report(conn)
    print(text)
    if args.out:
        args.out.write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
