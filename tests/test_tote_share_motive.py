"""Тесты модуля (А) «мотив поделиться»: признаки, пайплайны, загрузка модели, инференс."""

from __future__ import annotations

import json
import shutil

import numpy as np
import pandas as pd
import pytest

from src.models.tote_share_motive import common as C

pytest.importorskip("lightgbm", reason="см. requirements/sokolov.txt")

from src.models.tote_share_motive import predict as P


@pytest.fixture(scope="module")
def samples() -> pd.DataFrame:
    df = pd.read_csv(P.DEFAULT_SAMPLES_PATH)
    df = df[(df["pool"] == "main") & df["y_tote_l10"].notna()].reset_index(drop=True)
    return df.assign(y=df.y_tote_l10.astype(int), community_key=df.community_hash)


@pytest.fixture(scope="module")
def predictor() -> P.ToteSharePredictor:
    return P.load_predictor()


def test_features_do_not_contain_outcomes():
    assert len(set(C.FEATURE_COLUMNS)) == len(C.FEATURE_COLUMNS)
    assert not set(C.FEATURE_COLUMNS) & {*C.FORBIDDEN_COLUMNS, "post_key", "community_key",
                                         "published_at", "pool", "is_pinned"}


def test_load_and_predict_on_samples(predictor, samples):
    probs = predictor.predict_proba(samples)
    assert probs.shape == (len(samples),)
    assert np.all((probs >= 0) & (probs <= 1))
    ranked = predictor.rank_variants(samples.head(10).to_dict(orient="records"))
    assert list(ranked["rank"]) == list(range(1, 11))
    assert ranked["prob_share"].is_monotonic_decreasing
    # вход-словарь и пропуск в числовом признаке
    row = samples.iloc[0].to_dict() | {"video_duration_s": None}
    assert 0 <= predictor.predict_proba(row)[0] <= 1


def test_explain_matches_prediction(predictor, samples):
    x = samples.head(20)
    contrib = predictor.explain(x)
    assert set(contrib.columns) == set(C.FEATURE_COLUMNS)
    p = predictor.predict_proba(x)
    # логит = сумма вкладов + константа
    bias = np.log(p / (1 - p)) - contrib.sum(axis=1).to_numpy()
    assert np.ptp(bias) < 1e-6


def test_inference_time(predictor, samples):
    one, ten = P.measure_latency(predictor, samples, repeat=20)
    assert one < 100, f"1 пост: {one:.1f} мс"
    assert ten < 300, f"10 вариантов: {ten:.1f} мс"


def test_load_checks_hash_and_features(tmp_path, predictor, samples):
    mdir = tmp_path / "v1"
    shutil.copytree(P.DEFAULT_MODEL_DIR, mdir)
    meta_path = mdir / "metadata.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta_path.write_text(json.dumps(meta | {"model_sha256": "0" * 64}), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        P.load_predictor(mdir)
    meta_path.write_text(json.dumps(meta | {"features": meta["features"][:-1]}), encoding="utf-8")
    with pytest.raises(ValueError, match="Список признаков"):
        P.load_predictor(mdir)
    with pytest.raises(ValueError, match="Отсутствуют обязательные признаки"):
        predictor.predict_proba(samples.head(2).drop(columns=["text_len"]))
    with pytest.raises(TypeError):
        predictor.predict_proba("текст")


@pytest.mark.parametrize(
    ("name", "params"),
    [("logreg", {}), ("random_forest", {"n_estimators": 20}), ("lightgbm", {"n_estimators": 20}),
     ("mlp", {"hidden_layer_sizes": "8"})],
)
def test_all_algorithms_group_cv(samples, name, params):
    table, oof = C.cross_validate(lambda: C.make_model(name, params), samples)
    assert len(table) == 5 and np.all((oof >= 0) & (oof <= 1))


def test_splits_and_helpers(samples):
    dev, test = C.split_holdout(samples)
    assert not set(dev.community_key) & set(test.community_key)
    p = np.linspace(0, 1, len(test))
    assert C.paired_bootstrap_delta(test.y, p, p, test.community_key, n_boot=20)["delta"] == 0
    assert C.subgroup_metrics(test, p, "modality")["n"].sum() == len(test)
    with pytest.raises(ValueError, match="Неизвестный"):
        C.make_model("svm", {})


def test_main_runs(capsys):
    assert P.main([]) == 0
    assert "Латентность" in capsys.readouterr().out
