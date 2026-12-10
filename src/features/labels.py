"""Эталонная (Python) реализация правил меток (А) и (Ш).

Основная реализация — SQL-функции features.fn_label_tote / features.fn_label_engagement
(sql/feature_store.sql). Эта версия нужна для unit-тестов и для сверки с SQL:
обе должны давать одинаковые метки на одних и тех же данных.

Правило: y = 1, если ratio поста строго больше медианы ratio своего сообщества
внутри того же пула; посты со знаменателем ниже порога не участвуют; группы
(пул, сообщество) с числом постов < min_posts исключаются.
(А) TOTE «мотив поделиться»: ratio = R / L, порог по L (лайки).
(Ш) вовлечённость:           ratio = L / V, порог по V (просмотры).

Повторы текста (dedup_mode) — см. apply_dedup: для (А) по умолчанию max, для (Ш) keep_all.
"""

from __future__ import annotations

import pandas as pd

# Сравнение с медианой с допуском на ошибку округления float:
# значение, совпадающее с медианой с точностью REL_TOL, считается ничьей и даёт y = 0.
REL_TOL = 1e-12
ABS_TOL = 1e-15


def is_above(ratio: pd.Series, median: pd.Series) -> pd.Series:
    """ratio > median строго, с допуском на округление (ничья -> False)."""
    return (ratio - median) > (REL_TOL * median.abs() + ABS_TOL)


DEDUP_MODES = ("max", "first", "sum", "keep_all")


def apply_dedup(df: pd.DataFrame, mode: str) -> pd.DataFrame:
    """Обработать повторы текста внутри (пул, сообщество); добавить колонку n_copies.

    Повторы — строки с одинаковым непустым dup_key (если колонки нет, повторов нет).
    max — копия с максимальными V, затем L, затем самая ранняя; first — первая публикация;
    sum — первая публикация, V/L/R/C суммируются по копиям; keep_all — без изменений.
    """
    if mode not in DEDUP_MODES:
        raise ValueError(f"dedup_mode должен быть одним из {DEDUP_MODES}, получено {mode!r}")
    d = df.copy()
    d["n_copies"] = 1
    if mode == "keep_all" or "dup_key" not in d.columns:
        return d
    dup = d[d["dup_key"].notna()].copy()
    if dup.empty:
        return d
    keys = ["pool", "community_key", "dup_key"]
    time_cols = [c for c in ("published_at", "post_key") if c in dup.columns]
    max_cols = [c for c in ("views", "likes") if c in dup.columns] if mode == "max" else []
    dup = dup.sort_values(
        max_cols + time_cols,
        ascending=[False] * len(max_cols) + [True] * len(time_cols),
        na_position="last",
        kind="mergesort",
    )
    groups = dup.groupby(keys, sort=False)
    dup["n_copies"] = groups["dup_key"].transform("size")
    if mode == "sum":
        for col in ("views", "likes", "reposts", "comments"):
            if col in dup.columns:
                dup[col] = groups[col].transform("sum", min_count=1)
    kept = dup.drop_duplicates(keys, keep="first")
    return pd.concat([d[d["dup_key"].isna()], kept])


def label_by_group_median(
    df: pd.DataFrame,
    num_col: str,
    den_col: str,
    min_den: float,
    min_posts: int = 10,
    group_cols: tuple[str, ...] = ("pool", "community_key"),
    exclude_reposts_ads: bool = True,
    dedup_mode: str = "keep_all",
) -> pd.DataFrame:
    """Вернуть строки разметки с колонками ratio, group_median, n_group, y, n_copies."""
    d = df.copy()
    if exclude_reposts_ads:
        d = d[~d["is_repost"].astype(bool) & ~d["marked_as_ads"].astype(bool)]
    d = apply_dedup(d, dedup_mode)
    d = d[d[den_col].notna() & d[num_col].notna() & (d[den_col] >= min_den) & (d[den_col] > 0)]
    d = d.copy()
    d["n_group"] = d.groupby(list(group_cols))[den_col].transform("size")
    d = d[d["n_group"] >= min_posts].copy()
    d["ratio"] = d[num_col].astype("float64") / d[den_col].astype("float64")
    d["group_median"] = d.groupby(list(group_cols))["ratio"].transform("median")
    d["y"] = is_above(d["ratio"], d["group_median"]).astype("int8")
    return d


def label_tote(
    df: pd.DataFrame,
    min_likes: int = 10,
    min_posts: int = 10,
    exclude_reposts_ads: bool = True,
    dedup_mode: str = "max",
) -> pd.DataFrame:
    """(А): y_tote = 1, если R/L > медианы R/L сообщества в пуле, при L >= min_likes."""
    return label_by_group_median(
        df, "reposts", "likes", min_likes, min_posts,
        exclude_reposts_ads=exclude_reposts_ads, dedup_mode=dedup_mode,
    )


def label_engagement(
    df: pd.DataFrame, min_views: int = 100, min_posts: int = 10, exclude_reposts_ads: bool = True
) -> pd.DataFrame:
    """(Ш): y_eng = 1, если L/V > медианы L/V сообщества в пуле, при V >= min_views."""
    return label_by_group_median(
        df, "likes", "views", min_views, min_posts, exclude_reposts_ads=exclude_reposts_ads
    )
