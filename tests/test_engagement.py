"""Тесты модуля вовлечённости поста (Ш): схема, разбиения, валидация, инференс и время отклика."""

from __future__ import annotations

import json
import time
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import pytest
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from src.models.engagement.common import (
    CAT_FEATURES,
    FEATURE_COLUMNS,
    NUM_FEATURES,
    SEED,
    bootstrap_auc_by_community,
    compute_binary_metrics,
    mean_within_community_auc,
    split_group_holdout,
    split_temporal_holdout,
)
from src.models.engagement.predict import (
    DEFAULT_MODEL_DIR,
    DEFAULT_SAMPLES_PATH,
    load_predictor,
    sha256_file,
)

FORBIDDEN_LEAKAGE_COLS = {
    "views",
    "likes",
    "reposts",
    "comments",
    "post_key",
    "community_key",
    "published_at",
    "pool",
    "is_pinned",
    "y_eng",
    "ratio_lv",
}


def _load_main_samples() -> pd.DataFrame:
    df = pd.read_csv(DEFAULT_SAMPLES_PATH)
    return df[df["pool"] == "main"].copy().reset_index(drop=True)


def _make_dummy_artifact(tmp_path: Path, samples: pd.DataFrame) -> Path:
    """Собрать лёгкий sklearn-артефакт для проверки predict.py без зависимости от lightgbm."""
    pre = ColumnTransformer([
        ("cat", OneHotEncoder(handle_unknown="ignore"), list(CAT_FEATURES)),
        ("num", Pipeline([("imp", SimpleImputer(strategy="median")), ("sc", StandardScaler())]), list(NUM_FEATURES)),
    ])
    pipe = Pipeline([("pre", pre), ("clf", LogisticRegression(max_iter=500))])
    sub = samples.dropna(subset=["y_eng_v100"]).head(80)
    pipe.fit(sub[list(FEATURE_COLUMNS)], sub["y_eng_v100"].astype(int))

    mdir = tmp_path / "v1"
    mdir.mkdir()
    mpath = mdir / "model.joblib"
    joblib.dump(pipe, mpath)
    meta = {
        "model_name": "dummy_logreg",
        "model_file": "model.joblib",
        "model_sha256": sha256_file(mpath),
        "features": list(FEATURE_COLUMNS),
        "threshold": 0.5,
    }
    (mdir / "metadata.json").write_text(json.dumps(meta), encoding="utf-8")
    return mdir


def test_feature_schema_has_37_pre_pub_features():
    assert len(FEATURE_COLUMNS) == 37
    assert len(set(FEATURE_COLUMNS)) == 37
    assert FORBIDDEN_LEAKAGE_COLS.isdisjoint(set(FEATURE_COLUMNS))


def test_group_and_temporal_splits_have_no_leakage():
    rng = np.random.default_rng(SEED)
    rows = []
    for comm_idx in range(15):
        for post_idx in range(20):
            rows.append({
                "post_key": f"{comm_idx}_{post_idx}",
                "community_key": f"c{comm_idx}",
                "published_at": pd.Timestamp("2026-01-01", tz="UTC") + pd.Timedelta(hours=post_idx),
                "y_eng": int(rng.integers(0, 2)),
            })
    df = pd.DataFrame(rows)

    dev, test = split_group_holdout(df, n_splits=5, seed=SEED)
    assert set(dev["community_key"]).isdisjoint(set(test["community_key"]))
    assert len(dev) + len(test) == len(df)

    t_train, t_test = split_temporal_holdout(df, test_frac=0.2)
    assert len(t_train) + len(t_test) == len(df)
    for ckey in df["community_key"].unique():
        max_tr = t_train[t_train["community_key"] == ckey]["published_at"].max()
        min_te = t_test[t_test["community_key"] == ckey]["published_at"].min()
        assert max_tr < min_te


def test_metrics_and_bootstrap_helpers():
    y = np.array([0, 0, 1, 1, 0, 1, 0, 1, 1, 0])
    p = np.array([0.1, 0.2, 0.8, 0.9, 0.4, 0.7, 0.3, 0.6, 0.85, 0.25])
    g = np.array(["a"] * 5 + ["b"] * 5)
    m = compute_binary_metrics(y, p, threshold=0.5)
    assert m["roc_auc"] == pytest.approx(1.0)
    assert m["precision_at_20"] == pytest.approx(1.0)
    assert m["brier"] < 0.1

    w = mean_within_community_auc(y, p, g)
    assert w["n_communities"] == 2
    assert w["mean_auc"] == pytest.approx(1.0)

    b = bootstrap_auc_by_community(y, p, g, n_boot=50, seed=SEED)
    assert b["roc_auc"] == pytest.approx(1.0)
    assert b["ci_low"] <= b["ci_high"]


def test_predictor_validates_hash_and_features(tmp_path: Path):
    samples = _load_main_samples()
    mdir = _make_dummy_artifact(tmp_path, samples)

    pred = load_predictor(mdir)
    probs = pred.predict_proba(samples.head(5))
    assert probs.shape == (5,)
    assert np.all((probs >= 0.0) & (probs <= 1.0))

    # Проверка dict-входа и ранжирования
    ranked = pred.rank_variants(samples.head(4).to_dict(orient="records"))
    assert list(ranked["rank"]) == [1, 2, 3, 4]
    assert ranked["prob_eng"].is_monotonic_decreasing

    # Отсутствующий признак -> ValueError
    with pytest.raises(ValueError, match="Отсутствуют обязательные признаки"):
        pred.predict_proba(samples.head(2).drop(columns=["text_len"]))

    # Подделка SHA-256 -> ValueError
    meta_path = mdir / "metadata.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta["model_sha256"] = "0" * 64
    meta_path.write_text(json.dumps(meta), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        load_predictor(mdir)

    # Подделка списка признаков -> ValueError
    meta["model_sha256"] = sha256_file(mdir / "model.joblib")
    meta["features"] = meta["features"][:-1]
    meta_path.write_text(json.dumps(meta), encoding="utf-8")
    with pytest.raises(ValueError, match="Список признаков"):
        load_predictor(mdir)


def test_production_engagement_model_on_samples_and_latency():
    pytest.importorskip("lightgbm", reason="lightgbm не входит в базовый requirements.txt (см. requirements/shutkin.txt)")
    assert (DEFAULT_MODEL_DIR / "model.joblib").exists()
    assert (DEFAULT_MODEL_DIR / "metadata.json").exists()

    predictor = load_predictor(DEFAULT_MODEL_DIR)
    samples = _load_main_samples()
    assert len(samples) > 100

    # Прогрев
    one = samples.iloc[[0]]
    ten = samples.iloc[:10]
    predictor.predict_proba(one)

    t0 = time.perf_counter()
    for _ in range(20):
        p_one = predictor.predict_proba(one)
    ms_one = (time.perf_counter() - t0) / 20 * 1000
    assert p_one.shape == (1,)
    assert 0.0 <= p_one[0] <= 1.0
    assert ms_one < 100.0, f"Слишком медленный инференс 1 поста: {ms_one:.2f} мс"

    t0 = time.perf_counter()
    for _ in range(20):
        ranked = predictor.rank_variants(ten)
    ms_ten = (time.perf_counter() - t0) / 20 * 1000
    assert len(ranked) == 10
    assert ranked["prob_eng"].is_monotonic_decreasing
    assert ms_ten < 300.0, f"Слишком медленное ранжирование 10 вариантов: {ms_ten:.2f} мс"

    # Полный прогон на main-строках из samples
    eval_df = samples.dropna(subset=["y_eng_v100"])
    probs_all = predictor.predict_proba(eval_df)
    m = compute_binary_metrics(eval_df["y_eng_v100"].astype(int), probs_all, threshold=predictor.threshold)
    assert m["roc_auc"] > 0.5
