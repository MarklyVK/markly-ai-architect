import math

import pytest
from pydantic import ValidationError

from api.inference import post_features, uncertain_positions
from api.schemas import Post
from src.models.engagement.common import FEATURE_COLUMNS as ENGAGEMENT_FEATURES
from src.models.tote_share_motive.common import FEATURE_COLUMNS as SHARE_FEATURES

POST = {
    "id": "test-item",
    "text": "Рады встрече! #событие\nКогда? https://example.com/?n=1",
    "modality": "clip",
    "has_link": True,
    "published_at": "2026-12-11T22:15:00Z",
    "community_size": 1000,
}


@pytest.mark.parametrize(("field", "value"), [
    ("id", 1),
    ("text", None),
    ("modality", "audio"),
    ("has_link", 1),
    ("published_at", "2026-12-11"),
    ("published_at", "invalidTvalue"),
    ("published_at", 1_800_000_000),
    ("community_size", "5"),
    ("community_size", -5),
    ("community_size", True),
])
def test_strict_post_validation(field, value):
    with pytest.raises(ValidationError):
        Post.model_validate({**POST, field: value})


def test_post_features_reuse_training_formulas_and_cover_both_models():
    features = post_features(Post.model_validate(POST))
    assert set(ENGAGEMENT_FEATURES + SHARE_FEATURES) <= features.keys()
    assert features["modality"] == "clip"
    assert features["mod_clip"] == features["n_clip"] == features["n_video"] == 1
    assert features["mod_image"] == features["mod_video"] == features["mod_text"] == 0
    assert features["n_attachments"] == 2
    assert features["has_link"] is True
    assert features["n_urls"] == features["n_questions"] == features["n_exclamations"] == 1
    assert features["n_lines"] == 2
    assert features["n_hashtags"] == 1
    assert features["text_len"] == len(POST["text"])
    assert features["log_text_len"] == pytest.approx(math.log1p(len(POST["text"])))
    assert features["log_members"] == pytest.approx(math.log(1000))
    assert features["publish_hour"] == 1
    assert features["publish_dow"] == 6
    assert features["is_weekend"] == 1


@pytest.mark.parametrize("modality", ["text", "image", "video"])
def test_missing_features_and_moscow_timestamp(modality):
    features = post_features(Post.model_validate({
        **POST,
        "text": "",
        "modality": modality,
        "has_link": False,
        "published_at": "2026-12-11T22:15:00",
        "community_size": None,
    }))
    assert features["publish_hour"] == 22
    assert features["publish_dow"] == 5
    assert features["n_attachments"] == int(modality != "text")
    assert features["n_clip"] == features["has_text"] == 0
    assert features["stratum"] == features["size_bucket"] == "unknown"
    assert features["n_posts_prev_7d"] == features["has_full_7d_history"] == 0
    for name in ("log_members", "video_duration_s", "hours_since_prev_post", "size_bucket_ord"):
        assert math.isnan(features[name])


@pytest.mark.parametrize(("scores", "expected"), [
    ([], set()),
    ([0.93], {0}),
    ([0.0] * 8 + [0.51, 0.6], {8}),
    ([0.375, 0.625, 0.375] + [0.0] * 8, {0, 1}),
])
def test_uncertain_rule_rounds_up_and_resolves_ties(scores, expected):
    assert uncertain_positions(scores) == expected
