import json
from datetime import datetime, timedelta
from math import exp
from pathlib import Path
from time import perf_counter

import pandas as pd
import pytest
from fastapi.testclient import TestClient
from prometheus_client.parser import text_string_to_metric_families

from api.main import create_app
from api.model_registry import LOADERS, MODEL_ROOT, load_model
from api.schemas import MAX_AUDIENCE_ITEMS, MAX_POST_ITEMS
from src.models.tote_share_motive.predict import DEFAULT_MODEL_DIR

SAMPLES = Path(__file__).resolve().parents[2] / "data/samples"
AUDIENCE_ROUTE = "/v1/target-audience/predict"
AUDIENCE_MODEL_DIR = MODEL_ROOT / "target_audience/v1"
POSTS_ROUTE = "/v1/posts/score"


@pytest.fixture(scope="module")
def client():
    with TestClient(create_app()) as api_client:
        yield api_client


@pytest.fixture(scope="module")
def audience():
    records = json.loads((SAMPLES / "target_audience.json").read_text())
    return [
        {
            "id": f"community-{index}",
            "text": " ".join(record.get(field) or "" for field in ("title", "description")),
        }
        for index, record in enumerate(records)
    ]


@pytest.fixture(scope="module")
def posts():
    rows = pd.read_csv(SAMPLES / "features_labels_sample.csv").head(10)
    monday = datetime.fromisoformat("2026-12-07T00:00:00+03:00")
    return [
        {
            "id": row.post_hash,
            "text": f"Вымышленный пост {index + 1}!",
            "modality": row.modality,
            "has_link": bool(row.has_link),
            "published_at": (monday + timedelta(
                days=int(row.publish_dow) - 1, hours=int(row.publish_hour),
            )).isoformat(),
            "community_size": round(exp(row.log_members)),
        }
        for index, row in enumerate(rows.itertuples(index=False))
    ]


def test_health_and_metadata(client):
    assert client.get("/health").json() == {"status": "ok"}
    response = client.get("/v1/models")
    assert response.status_code == 200
    models = response.json()
    assert [model["name"] for model in models] == ["target_audience", "engagement", "share_motive"]
    for model in models:
        assert set(model) == {"name", "version", "trained_at", "metrics"}
        assert model["version"] == "v1"
        assert model["trained_at"].startswith("2026-")
        assert model["metrics"]


def test_target_audience_contract(client, audience):
    batch = [
        *audience,
        {"id": "uncertain-community", "text": "Пельмени на дом"},
        {"id": "takeaway-community", "text": "Вымышленный магазин кулинарии. Самовывоз горячих обедов"},
    ]
    metadata = json.loads((AUDIENCE_MODEL_DIR / "metadata.json").read_text())
    tau = metadata["uncertain"]["tau"]
    response = client.post(AUDIENCE_ROUTE, json={"items": batch})
    assert response.status_code == 200
    content = response.json()
    assert set(content) == {"model", "version", "items"}
    assert content["model"] == "target_audience"
    assert content["version"] == "v1"
    assert [item["id"] for item in content["items"]] == [row["id"] for row in batch]
    for item in content["items"]:
        assert set(item) == {"id", "score", "label", "uncertain"}
        assert 0 <= item["score"] <= 1
        assert item["label"] == int(item["score"] >= 0.5)
        assert item["uncertain"] is (abs(item["score"] - 0.5) < tau)
    assert {item["uncertain"] for item in content["items"]} == {True, False}


def test_single_confident_community_is_not_uncertain(client):
    community = {"id": "confident-community", "text": "Доставка пиццы и роллов"}
    response = client.post(AUDIENCE_ROUTE, json={"items": [community]})
    assert response.status_code == 200
    (item,) = response.json()["items"]
    assert item["score"] < 0.07
    assert item["uncertain"] is False


def test_audience_uncertain_is_independent_of_batch(client, audience):
    community = audience[1]
    flags = []
    for batch in ([community, audience[0]], [audience[2], community, audience[4]]):
        response = client.post(AUDIENCE_ROUTE, json={"items": batch})
        assert response.status_code == 200
        items = {item["id"]: item for item in response.json()["items"]}
        flags.append(items[community["id"]]["uncertain"])
    assert flags[0] is flags[1]


def test_score_ten_real_posts_under_300_ms(client, posts):
    assert len(posts) == 10
    assert client.post(POSTS_ROUTE, json={"items": posts}).status_code == 200  # Warm up.
    started = perf_counter()
    response = client.post(POSTS_ROUTE, json={"items": posts})
    elapsed = perf_counter() - started
    assert response.status_code == 200
    assert elapsed < 0.3, f"10 posts took {elapsed * 1000:.1f} ms"
    result = response.json()
    assert set(result) == {"items", "versions"}
    assert result["versions"] == {"engagement": "v1", "share_motive": "v1"}
    assert [item["id"] for item in result["items"]] == [post["id"] for post in posts]
    for item in result["items"]:
        assert set(item) == {"id", "engagement", "share_motive"}
        assert 0 <= item["engagement"] <= 1
        assert 0 <= item["share_motive"] <= 1


@pytest.mark.parametrize("route", [AUDIENCE_ROUTE, POSTS_ROUTE])
def test_empty_list_is_rejected(client, route):
    assert client.post(route, json={"items": []}).status_code == 422


@pytest.mark.parametrize(("route", "inputs", "limit"), [
    (AUDIENCE_ROUTE, "audience", MAX_AUDIENCE_ITEMS),
    (POSTS_ROUTE, "posts", MAX_POST_ITEMS),
])
def test_batch_limit(client, request, route, inputs, limit):
    row = request.getfixturevalue(inputs)[0]
    assert client.post(route, json={"items": [row] * limit}).status_code == 200
    assert client.post(route, json={"items": [row] * (limit + 1)}).status_code == 422


def test_invalid_input_is_422_without_text(client, posts, capsys):
    text = "секретный текст только для проверки журнала"
    bad_post = {**posts[0], "modality": "invalid", "text": text}
    assert client.post(POSTS_ROUTE, json={"items": [bad_post]}).status_code == 422
    assert client.post(POSTS_ROUTE, json={"items": [{**posts[0], "text": text}]}).status_code == 200
    logs = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(
        entry == {"event": "post_scored", "id": posts[0]["id"], "text_length": len(text)}
        for entry in logs
    )
    assert all(text not in str(entry) for entry in logs)


def test_metrics(client, audience, posts):
    assert client.post(AUDIENCE_ROUTE, json={"items": audience}).status_code == 200
    assert client.post(POSTS_ROUTE, json={"items": posts}).status_code == 200
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "text/plain" in response.headers["content-type"]
    samples = [sample for metric in text_string_to_metric_families(response.text)
               for sample in metric.samples]
    assert {
        sample.labels["model"] for sample in samples
        if sample.name == "ml_service_model_score_count" and sample.value > 0
    } == {"target_audience", "engagement", "share_motive"}
    for route in (AUDIENCE_ROUTE, POSTS_ROUTE):
        assert any(
            x.name == "ml_service_requests_total" and x.labels["endpoint"] == route
            and x.labels["status"] == "200" and x.value > 0 for x in samples
        )
        assert any(
            x.name == "ml_service_request_duration_seconds_bucket"
            and x.labels["endpoint"] == route and x.value > 0 for x in samples
        )


def test_checksum_failure_returns_503_and_other_model_works(
    monkeypatch, tmp_path, posts, audience,
):
    (tmp_path / "metadata.json").write_bytes((DEFAULT_MODEL_DIR / "metadata.json").read_bytes())
    (tmp_path / "model.joblib").write_bytes(b"bad checksum")
    load_share = LOADERS["share_motive"]
    monkeypatch.setitem(LOADERS, "share_motive", lambda _directory: load_share(tmp_path))
    with TestClient(create_app()) as degraded:
        assert degraded.get("/health").status_code == 503
        assert degraded.get("/v1/models").status_code == 503
        assert degraded.post(POSTS_ROUTE, json={"items": posts}).status_code == 503
        assert degraded.post(AUDIENCE_ROUTE, json={"items": audience}).status_code == 200


def test_missing_uncertain_tau_returns_503(monkeypatch, tmp_path, posts, audience):
    model_dir = tmp_path / "target_audience/v1"
    model_dir.mkdir(parents=True)
    metadata = json.loads((AUDIENCE_MODEL_DIR / "metadata.json").read_text())
    del metadata["uncertain"]["tau"]
    (model_dir / "metadata.json").write_text(json.dumps(metadata))
    (model_dir / "model.joblib").symlink_to(AUDIENCE_MODEL_DIR / "model.joblib")

    loader = LOADERS["target_audience"]
    with pytest.raises(ValueError, match=r"Missing uncertain\.tau"):
        load_model("target_audience", loader, root=tmp_path)

    def load_from_test_root(name, loader):
        return load_model(name, loader, root=tmp_path if name == "target_audience" else MODEL_ROOT)

    monkeypatch.setattr("api.main.load_model", load_from_test_root)
    with TestClient(create_app()) as degraded:
        assert degraded.get("/health").status_code == 503
        assert degraded.post(AUDIENCE_ROUTE, json={"items": audience}).status_code == 503
        assert degraded.post(POSTS_ROUTE, json={"items": posts}).status_code == 200
