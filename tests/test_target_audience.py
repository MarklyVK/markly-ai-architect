import json
import time

import numpy as np
import pytest
from threadpoolctl import threadpool_limits

from src.models.target_audience.predict import MODEL_DIR, SAMPLE, load_model


@pytest.fixture(scope="module")
def model():
    return load_model()


@pytest.fixture(scope="module")
def communities():
    return json.loads(SAMPLE.read_text(encoding="utf-8"))


@pytest.fixture
def metadata():
    return json.loads((MODEL_DIR / "metadata.json").read_text(encoding="utf-8"))


def test_load_model_validates_feature_order(tmp_path, metadata):
    metadata["features"].reverse()
    (tmp_path / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    with pytest.raises(ValueError, match="Expected model features"):
        load_model(tmp_path)


def test_load_model_validates_hash_before_deserialization(tmp_path, metadata):
    (tmp_path / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    (tmp_path / "model.joblib").write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        load_model(tmp_path)


def test_predict_on_synthetic_samples(model, communities):
    results = [model.predict(**record) for record in communities]
    assert all(0 <= result["score"] <= 1 for result in results)
    assert [result["prediction"] for result in results] == [1, 0, 0, 0, 1]
    assert results[2] == results[3]  # The title contains only masked words.


def test_shortlist_rounds_up_and_resolves_ties(model, communities):
    tied = [communities[0]] * 6
    assert model.shortlist(tied) == [0, 1]
    assert model.shortlist(communities) == [0]
    assert model.shortlist([]) == []


def test_single_community_inference_p95_below_50_ms(model, communities):
    long_record = {
        "title": "Вымышленная мастерская",
        "description": "Собираемся по выходным для наблюдения за звёздами. " * 70,
    }
    records = (communities + [long_record]) * 25
    with threadpool_limits(limits=1):
        for record in records[:12]:
            model.predict(**record)
        durations = []
        for record in records:
            start = time.perf_counter_ns()
            model.predict(**record)
            durations.append((time.perf_counter_ns() - start) / 1e6)
    p95 = np.percentile(durations, 95)
    assert p95 < 50, f"CPU inference p95: {p95:.2f} ms"
