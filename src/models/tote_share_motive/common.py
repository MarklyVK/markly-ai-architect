"""Задача (А) «мотив поделиться»: выборка, признаки, разбиения.

y = 1, если R/L поста строго больше медианы R/L своего сообщества (пул main, L >= 10,
повторы текста — режим max). Признаки — только известные до публикации (features.post_features);
V, L, R, C в признаки не входят. Метрики и разбиения общие с задачей (Ш).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import psycopg
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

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


TIME_CAT: tuple[str, ...] = shared.TIME_CAT_FEATURES
PLAIN_NUM: tuple[str, ...] = tuple(c for c in NUM_FEATURES if c not in TIME_CAT)
METRIC_NAMES = ("roc_auc", "pr_auc", "precision_at_20", "f1", "accuracy", "brier", "within_auc")


def preprocessor(scale: bool = True, numeric: tuple[str, ...] = PLAIN_NUM) -> ColumnTransformer:
    """One-hot для категорий (включая час и день недели); медиана и масштаб для чисел."""
    steps = [("impute", SimpleImputer(strategy="median"))]
    if scale:
        steps.append(("scale", StandardScaler()))
    return ColumnTransformer(
        [
            ("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False),
             list(CAT_FEATURES + TIME_CAT)),
            ("num", Pipeline(steps), list(numeric)),
        ]
    )


def make_logreg(c: float = 1.0) -> Pipeline:
    return Pipeline(
        [("prep", preprocessor()), ("clf", LogisticRegression(C=c, max_iter=5000))]
    )


def evaluate(y, prob, groups, threshold: float = 0.5) -> dict[str, float]:
    """Все метрики из требований 1.1."""
    out = shared.compute_binary_metrics(y, prob, threshold=threshold)
    out["within_auc"] = shared.mean_within_community_auc(y, prob, groups)["mean_auc"]
    return out


def cv_folds(df: pd.DataFrame, n_splits: int = 5) -> list[tuple]:
    """Фолды по сообществам на части разработки."""
    cv = StratifiedGroupKFold(n_splits=n_splits, shuffle=True, random_state=SEED)
    return list(cv.split(df, df[TARGET], groups=df["community_key"]))


def cross_validate(factory, df: pd.DataFrame, columns=FEATURE_COLUMNS):
    """Вернуть (таблицу метрик по фолдам, out-of-fold вероятности)."""
    rows, oof = [], np.zeros(len(df))
    for train, valid in cv_folds(df):
        model = factory().fit(df.iloc[train][list(columns)], df.iloc[train][TARGET])
        va = df.iloc[valid]
        oof[valid] = model.predict_proba(va[list(columns)])[:, 1]
        rows.append(evaluate(va[TARGET], oof[valid], va["community_key"]))
    return pd.DataFrame(rows)[list(METRIC_NAMES)], oof


def subgroup_metrics(df: pd.DataFrame, prob, by: str, threshold: float = 0.5) -> pd.DataFrame:
    """Метрики по подгруппам (модальность, тематика, размер сообщества)."""
    d = df.assign(_p=np.asarray(prob))
    rows = {}
    for key, g in d.groupby(by):
        both = g[TARGET].nunique() == 2
        rows[key] = {
            "n": len(g),
            "base_rate": g[TARGET].mean(),
            "roc_auc": roc_auc_score(g[TARGET], g["_p"]) if both else np.nan,
            "accuracy": ((g["_p"] >= threshold).astype(int) == g[TARGET]).mean(),
        }
    return pd.DataFrame(rows).T


ALGORITHMS = ("logreg", "random_forest", "lightgbm", "mlp")


def make_model(name: str, params: dict, numeric: tuple[str, ...] = PLAIN_NUM) -> Pipeline:
    """Пайплайн «предобработка + алгоритм» по имени и гиперпараметрам."""
    p = dict(params)
    scale = name in ("logreg", "mlp")
    if name == "logreg":
        clf = LogisticRegression(max_iter=5000, **p)
    elif name == "random_forest":
        clf = RandomForestClassifier(n_jobs=-1, random_state=SEED, **p)
    elif name == "lightgbm":
        from lightgbm import LGBMClassifier

        clf = LGBMClassifier(random_state=SEED, n_jobs=4, verbose=-1, subsample_freq=1, **p)
    elif name == "mlp":
        p["hidden_layer_sizes"] = tuple(int(x) for x in str(p["hidden_layer_sizes"]).split("-"))
        clf = MLPClassifier(early_stopping=True, max_iter=200, random_state=SEED, **p)
    else:
        raise ValueError(f"Неизвестный алгоритм: {name!r}")
    prep = preprocessor(scale=scale, numeric=numeric).set_output(transform="default")
    return Pipeline([("prep", prep), ("clf", clf)])


def paired_bootstrap_delta(y, prob_a, prob_b, groups, n_boot: int = 2000) -> dict[str, float]:
    """ROC AUC(b) − ROC AUC(a): кластерный парный бутстреп по сообществам."""
    d = pd.DataFrame({"y": np.asarray(y), "a": prob_a, "b": prob_b, "g": np.asarray(groups)})
    clusters = [g[["y", "a", "b"]].to_numpy() for _, g in d.groupby("g", sort=False)]
    rng = np.random.default_rng(SEED)
    deltas = []
    for _ in range(n_boot):
        s = np.vstack([clusters[i] for i in rng.integers(0, len(clusters), len(clusters))])
        deltas.append(roc_auc_score(s[:, 0], s[:, 2]) - roc_auc_score(s[:, 0], s[:, 1]))
    deltas = np.asarray(deltas)
    return {
        "delta": float(roc_auc_score(d.y, d.b) - roc_auc_score(d.y, d.a)),
        "ci_low": float(np.percentile(deltas, 2.5)),
        "ci_high": float(np.percentile(deltas, 97.5)),
        "p_value_le_0": float(np.mean(deltas <= 0)),
    }
