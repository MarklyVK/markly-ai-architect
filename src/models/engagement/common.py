"""Общие функции и схема признаков для задачи (Ш): вовлечённость поста (L/V).

Использует только признаки из features.post_features (37 шт., известны до публикации).
Целевая переменная строится по правилу (Ш): L/V > медианы сообщества в пуле, V >= 100,
без репостов и рекламы, >= 10 постов в сообществе.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import psycopg
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    brier_score_loss,
    f1_score,
    roc_auc_score,
)
from sklearn.model_selection import StratifiedGroupKFold

from src.features.labels import label_engagement
from src.utils.db import connect

SEED = 20261207

# Ровно 37 признаков из features.post_features (без служебных post_key, community_key, published_at и pool).
CAT_FEATURES: tuple[str, ...] = ("modality", "stratum", "size_bucket")
TIME_CAT_FEATURES: tuple[str, ...] = ("publish_hour", "publish_dow")
NUM_FEATURES: tuple[str, ...] = (
    "mod_text",
    "mod_image",
    "mod_video",
    "mod_clip",
    "n_photo",
    "n_video",
    "n_clip",
    "n_attachments",
    "has_link",
    "has_poll",
    "has_audio",
    "has_doc",
    "video_duration_s",
    "has_text",
    "text_len",
    "log_text_len",
    "n_words",
    "n_lines",
    "n_emoji",
    "n_hashtags",
    "n_mentions",
    "n_urls",
    "n_questions",
    "n_exclamations",
    "publish_hour",
    "publish_dow",
    "is_weekend",
    "is_repost",
    "marked_as_ads",
    "size_bucket_ord",
    "log_members",
    "hours_since_prev_post",
    "n_posts_prev_7d",
    "has_full_7d_history",
)
FEATURE_COLUMNS: tuple[str, ...] = CAT_FEATURES + NUM_FEATURES
assert len(FEATURE_COLUMNS) == 37


def load_engagement_frame(
    conn: psycopg.Connection | None = None,
    *,
    pool: str = "main",
    drop_dup_text: bool = True,
    min_views: int = 100,
    min_posts: int = 10,
) -> pd.DataFrame:
    """Загрузить выборку задачи (Ш) из PostgreSQL.

    При drop_dup_text=True (основной режим) удаляются посты с flag_dup_text=True,
    затем метка y_eng пересчитывается функцией label_engagement (медиана и фильтр
    >= min_posts постов в сообществе пересчитываются заново).
    """
    query = """
        SELECT pf.*,
               cp.views,
               cp.likes,
               cp.reposts,
               cp.comments,
               cp.flag_dup_text,
               cp.flag_outlier_views,
               cp.flag_text_empty,
               le.y_eng AS y_eng_stored,
               le.ratio_lv AS ratio_lv_stored,
               le.community_median AS community_median_stored
        FROM features.post_features pf
        JOIN cleaned.posts cp ON cp.post_key = pf.post_key
        JOIN features.labels_engagement le
          ON le.post_key = pf.post_key AND le.min_views = %s
        WHERE pf.pool = %s
        ORDER BY pf.published_at, pf.post_key
    """
    own_conn = conn is None
    if own_conn:
        conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(query, (min_views, pool))
            cols = [d.name for d in cur.description]
            df = pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        if own_conn:
            conn.close()

    if drop_dup_text:
        df = df[~df["flag_dup_text"].astype(bool)].copy()
        labeled = label_engagement(
            df, min_views=min_views, min_posts=min_posts, exclude_reposts_ads=True
        )
        df = df.merge(
            labeled[["post_key", "ratio", "group_median", "n_group", "y"]].rename(
                columns={
                    "ratio": "ratio_lv",
                    "group_median": "community_median",
                    "n_group": "n_community_posts",
                    "y": "y_eng",
                }
            ),
            on="post_key",
            how="inner",
        )
    else:
        df = df.copy()
        df["ratio_lv"] = df["ratio_lv_stored"]
        df["community_median"] = df["community_median_stored"]
        df["n_community_posts"] = df.groupby("community_key")["post_key"].transform("size")
        df["y_eng"] = df["y_eng_stored"].astype("int8")

    return df.sort_values(["published_at", "post_key"]).reset_index(drop=True)


def split_group_holdout(
    df: pd.DataFrame,
    target_col: str = "y_eng",
    group_col: str = "community_key",
    n_splits: int = 5,
    seed: int = SEED,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Разбить данные на dev (80% сообществ) и отложенный test (20% сообществ)."""
    sgkf = StratifiedGroupKFold(n_splits=n_splits, shuffle=True, random_state=seed)
    dev_idx, test_idx = next(sgkf.split(df, df[target_col], groups=df[group_col]))
    return df.iloc[dev_idx].reset_index(drop=True), df.iloc[test_idx].reset_index(drop=True)


def split_temporal_holdout(
    df: pd.DataFrame,
    group_col: str = "community_key",
    test_frac: float = 0.2,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Временное разбиение: последние test_frac постов каждого сообщества — в тест."""
    ordered = df.sort_values([group_col, "published_at", "post_key"]).reset_index(drop=True)
    ranks = ordered.groupby(group_col).cumcount()
    sizes = ordered.groupby(group_col)[group_col].transform("size")
    cutoff = np.floor(sizes * (1.0 - test_frac)).astype(int)
    is_test = ranks >= cutoff
    return (
        ordered[~is_test].sort_values(["published_at", "post_key"]).reset_index(drop=True),
        ordered[is_test].sort_values(["published_at", "post_key"]).reset_index(drop=True),
    )


def precision_at_fraction(y_true: np.ndarray, y_prob: np.ndarray, frac: float = 0.2) -> float:
    """Precision среди топ-frac наиболее уверенных положительных прогнозов."""
    y_true_arr = np.asarray(y_true)
    y_prob_arr = np.asarray(y_prob)
    k = max(1, int(np.floor(len(y_prob_arr) * frac)))
    order = np.argsort(y_prob_arr, kind="mergesort")[::-1][:k]
    return float(y_true_arr[order].mean())


def compute_binary_metrics(
    y_true: np.ndarray | pd.Series,
    y_prob: np.ndarray | pd.Series,
    threshold: float = 0.5,
    top_frac: float = 0.2,
) -> dict[str, float]:
    """Рассчитать набор метрик классификации, ранжирования и калибровки."""
    yt = np.asarray(y_true, dtype=int)
    yp = np.asarray(y_prob, dtype=float)
    y_pred = (yp >= threshold).astype(int)
    return {
        "n": len(yt),
        "base_rate": float(yt.mean()),
        "roc_auc": float(roc_auc_score(yt, yp)),
        "pr_auc": float(average_precision_score(yt, yp)),
        "precision_at_20": precision_at_fraction(yt, yp, frac=top_frac),
        "f1": float(f1_score(yt, y_pred, zero_division=0)),
        "accuracy": float(accuracy_score(yt, y_pred)),
        "brier": float(brier_score_loss(yt, yp)),
    }


def mean_within_community_auc(
    y_true: np.ndarray | pd.Series,
    y_prob: np.ndarray | pd.Series,
    groups: np.ndarray | pd.Series,
) -> dict[str, float]:
    """Средний ROC AUC внутри каждого сообщества (имитация ранжирования вариантов в группе)."""
    tmp = pd.DataFrame({"y": np.asarray(y_true, dtype=int), "p": np.asarray(y_prob), "g": groups})
    aucs: list[float] = []
    for _, grp in tmp.groupby("g"):
        if grp["y"].nunique() < 2:
            continue
        aucs.append(float(roc_auc_score(grp["y"], grp["p"])))
    if not aucs:
        return {"n_communities": 0, "mean_auc": float("nan"), "median_auc": float("nan")}
    arr = np.asarray(aucs)
    return {
        "n_communities": len(arr),
        "mean_auc": float(arr.mean()),
        "median_auc": float(np.median(arr)),
    }


def bootstrap_auc_by_community(
    y_true: np.ndarray | pd.Series,
    y_prob: np.ndarray | pd.Series,
    groups: np.ndarray | pd.Series,
    n_boot: int = 2000,
    seed: int = SEED,
) -> dict[str, float]:
    """Кластерный бутстреп ROC AUC по сообществам (95%-й ДИ и одностороннее p-value > 0.5)."""
    df = pd.DataFrame(
        {"y": np.asarray(y_true, dtype=int), "p": np.asarray(y_prob, dtype=float), "g": groups}
    )
    point = float(roc_auc_score(df["y"], df["p"]))
    clusters = [grp[["y", "p"]].to_numpy() for _, grp in df.groupby("g", sort=False)]
    n_clusters = len(clusters)
    rng = np.random.default_rng(seed)
    boot_aucs: list[float] = []
    for _ in range(n_boot):
        idx = rng.integers(0, n_clusters, size=n_clusters)
        sample = np.vstack([clusters[i] for i in idx])
        if len(np.unique(sample[:, 0])) < 2:
            continue
        boot_aucs.append(float(roc_auc_score(sample[:, 0], sample[:, 1])))
    arr = np.asarray(boot_aucs)
    return {
        "roc_auc": point,
        "ci_low": float(np.percentile(arr, 2.5)),
        "ci_high": float(np.percentile(arr, 97.5)),
        "std": float(arr.std(ddof=1)),
        "p_value_le_05": float(np.mean(arr <= 0.5)),
        "n_boot": len(arr),
    }
