"""Задача (А) «мотив поделиться»: выборка, признаки, разбиения.

y = 1, если R/L поста строго больше медианы R/L своего сообщества (пул main, L >= 10,
повторы текста — режим max). Признаки — только известные до публикации (features.post_features);
V, L, R, C в признаки не входят. Метрики и разбиения общие с задачей (Ш).
"""

from __future__ import annotations

import pandas as pd
import psycopg

from src.models.engagement import common as shared
from src.utils.db import connect

SEED = 20261204
TARGET = "y"

# В выборке (А) репостов и рекламы нет, а клипы — отдельный пул: эти колонки постоянны.
_CONSTANT = {"is_repost", "marked_as_ads", "mod_clip", "n_clip"}
CAT_FEATURES: tuple[str, ...] = shared.CAT_FEATURES
NUM_FEATURES: tuple[str, ...] = tuple(c for c in shared.NUM_FEATURES if c not in _CONSTANT)
FEATURE_COLUMNS: tuple[str, ...] = CAT_FEATURES + NUM_FEATURES
FORBIDDEN_COLUMNS: tuple[str, ...] = (
    "views", "likes", "reposts", "comments", "ratio_rl", "community_median", "y", "y_tote",
    "n_community_posts", "n_copies",
)


def load_frame(
    conn: psycopg.Connection | None = None,
    *,
    min_likes: int = 10,
    dedup_mode: str = "max",
    pool: str = "main",
) -> pd.DataFrame:
    """Признаки + метка (А) из PostgreSQL; метки считает features.fn_label_tote."""
    query = """
        SELECT pf.*, l.likes, l.reposts, l.ratio_rl, l.community_median, l.n_copies, l.y_tote AS y
        FROM features.fn_label_tote(%s, 10, true, %s) l
        JOIN features.post_features pf ON pf.post_key = l.post_key
        WHERE l.pool = %s
        ORDER BY pf.published_at, pf.post_key
    """
    own = conn is None
    conn = conn or connect()
    try:
        with conn.cursor() as cur:
            cur.execute(query, (min_likes, dedup_mode, pool))
            df = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
    finally:
        if own:
            conn.close()
    return df


def split_holdout(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """80 % сообществ на разработку и 20 % в отложенный тест (стратификация по y)."""
    return shared.split_group_holdout(df, target_col=TARGET, seed=SEED)
