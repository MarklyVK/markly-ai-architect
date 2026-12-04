"""Эталонная (Python) реализация правил меток (А) и (Ш).

Основная реализация — SQL-функции features.fn_label_tote / features.fn_label_engagement
(sql/feature_store.sql). Эта версия нужна для unit-тестов и для сверки с SQL:
обе должны давать одинаковые метки на одних и тех же данных.

Правило: y = 1, если ratio поста строго больше медианы ratio своего сообщества
внутри того же пула; посты со знаменателем ниже порога не участвуют; группы
(пул, сообщество) с числом постов < min_posts исключаются.
(А) TOTE «мотив поделиться»: ratio = R / L, порог по L (лайки).
(Ш) вовлечённость:           ratio = L / V, порог по V (просмотры).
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


def label_by_group_median(
    df: pd.DataFrame,
    num_col: str,
    den_col: str,
    min_den: float,
    min_posts: int = 10,
    group_cols: tuple[str, ...] = ("pool", "community_key"),
    exclude_reposts_ads: bool = True,
) -> pd.DataFrame:
    """Вернуть строки, вошедшие в разметку, с колонками ratio, group_median, n_group, y."""
    d = df.copy()
    if exclude_reposts_ads:
        d = d[~d["is_repost"].astype(bool) & ~d["marked_as_ads"].astype(bool)]
    d = d[d[den_col].notna() & d[num_col].notna() & (d[den_col] >= min_den) & (d[den_col] > 0)]
    d = d.copy()
    d["n_group"] = d.groupby(list(group_cols))[den_col].transform("size")
    d = d[d["n_group"] >= min_posts].copy()
    d["ratio"] = d[num_col].astype("float64") / d[den_col].astype("float64")
    d["group_median"] = d.groupby(list(group_cols))["ratio"].transform("median")
    d["y"] = is_above(d["ratio"], d["group_median"]).astype("int8")
    return d


def label_tote(
    df: pd.DataFrame, min_likes: int = 10, min_posts: int = 10, exclude_reposts_ads: bool = True
) -> pd.DataFrame:
    """(А): y_tote = 1, если R/L > медианы R/L сообщества в пуле, при L >= min_likes."""
    return label_by_group_median(
        df, "reposts", "likes", min_likes, min_posts, exclude_reposts_ads=exclude_reposts_ads
    )


def label_engagement(
    df: pd.DataFrame, min_views: int = 100, min_posts: int = 10, exclude_reposts_ads: bool = True
) -> pd.DataFrame:
    """(Ш): y_eng = 1, если L/V > медианы L/V сообщества в пуле, при V >= min_views."""
    return label_by_group_median(
        df, "likes", "views", min_views, min_posts, exclude_reposts_ads=exclude_reposts_ads
    )
