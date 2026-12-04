"""Статистики сообщества «из прошлого» для каждого поста (слой enriched).

Для поста, опубликованного в момент t, берутся только посты того же сообщества,
опубликованные не позже t - lag (по умолчанию 7 суток): к моменту t у них уже есть
итоговый замер на возрасте 7 суток. Так в признаки не попадает информация из будущего.

Допущение: у постов из бэкфилла итоговый замер сделан позже, чем t + 7 сут;
считаем, что после 7 суток счётчики почти не растут.
"""

from __future__ import annotations

import bisect
import math
from collections.abc import Iterable

import pandas as pd

LAG = pd.Timedelta(days=7)

# имя метрики -> (числитель, знаменатель, минимальный знаменатель)
RATIOS: dict[str, tuple[str, str, int]] = {
    "rho_r": ("reposts", "views", 1),
    "rho_l": ("likes", "views", 1),
    "rho_c": ("comments", "views", 1),
    "r_per_l": ("reposts", "likes", 1),
}
OUT_COLUMNS = ["post_key", "past_n_posts"] + [
    f"past_{stat}_{name}" for name in RATIOS for stat in ("mean", "median")
]


class _RunningStats:
    """Отсортированный список значений: среднее и медиана за O(1) после вставки."""

    def __init__(self) -> None:
        self.values: list[float] = []
        self.total = 0.0

    def add(self, x: float) -> None:
        bisect.insort(self.values, x)
        self.total += x

    def mean(self) -> float | None:
        return self.total / len(self.values) if self.values else None

    def median(self) -> float | None:
        n = len(self.values)
        if n == 0:
            return None
        mid = n // 2
        if n % 2:
            return self.values[mid]
        return (self.values[mid - 1] + self.values[mid]) / 2


def _ratio(num: object, den: object, min_den: int) -> float | None:
    if num is None or den is None:
        return None
    if isinstance(num, float) and math.isnan(num):
        return None
    if isinstance(den, float) and math.isnan(den):
        return None
    if den < min_den or den <= 0:
        return None
    return float(num) / float(den)


def _community_history(group: pd.DataFrame, lag: pd.Timedelta) -> Iterable[dict]:
    group = group.sort_values(["published_at", "post_key"])
    source = group[group["eligible"]].sort_values("published_at")
    src_rows = source.to_dict("records")
    stats = {name: _RunningStats() for name in RATIOS}
    j = 0
    n_past = 0
    for row in group.itertuples(index=False):
        cutoff = row.published_at - lag
        while j < len(src_rows) and src_rows[j]["published_at"] <= cutoff:
            s = src_rows[j]
            n_past += 1
            for name, (num, den, min_den) in RATIOS.items():
                r = _ratio(s[num], s[den], min_den)
                if r is not None:
                    stats[name].add(r)
            j += 1
        out = {"post_key": row.post_key, "past_n_posts": n_past}
        for name, st in stats.items():
            out[f"past_mean_{name}"] = st.mean()
            out[f"past_median_{name}"] = st.median()
        yield out


def community_history(posts: pd.DataFrame, lag: pd.Timedelta = LAG) -> pd.DataFrame:
    """posts: post_key, community_key, published_at, views, likes, reposts, comments, eligible.

    eligible — пост может служить «прошлым» (зрелый, не репост, не реклама).
    Возвращает по строке на каждый пост из posts с колонками OUT_COLUMNS.
    """
    posts = posts.copy()
    for col in ("views", "likes", "reposts", "comments"):
        posts[col] = pd.to_numeric(posts[col], errors="coerce").astype("float64")
    posts["eligible"] = posts["eligible"].fillna(False).astype(bool)
    rows: list[dict] = []
    for _, group in posts.groupby("community_key", sort=False):
        rows.extend(_community_history(group, lag))
    return pd.DataFrame(rows, columns=OUT_COLUMNS)
