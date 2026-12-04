"""Модальность, вложения и признаки текста (src/features/content.py)."""

import json

import pytest

from src.features.content import (
    attachment_features,
    modality,
    parse_attachments,
    pool_of,
    post_content_row,
    text_features,
)

PHOTO = {"type": "photo"}
VIDEO = {"type": "video", "video_type": "video", "duration": 30}
CLIP = {"type": "video", "video_type": "short_video", "duration": 12}
LIVE = {"type": "video", "video_type": "live"}


@pytest.mark.parametrize(
    ("atts", "n_photo", "n_video", "expected"),
    [
        ([CLIP, VIDEO, PHOTO], 1, 2, "clip"),  # клип важнее всего
        ([PHOTO, CLIP], 1, 1, "clip"),
        ([VIDEO, PHOTO], 1, 1, "video"),  # видео важнее фото
        ([LIVE], 0, 1, "video"),  # live, music_video и др. — обычное видео
        ([], 0, 1, "video"),  # только счётчик n_video
        ([PHOTO, PHOTO], 2, 0, "image"),
        ([], 3, 0, "image"),  # только счётчик n_photo
        ([{"type": "link"}, {"type": "poll"}], 0, 0, "text"),
        ([], 0, 0, "text"),
        ([], None, None, "text"),
    ],
)
def test_modality_priority(atts, n_photo, n_video, expected):
    assert modality(atts, n_photo, n_video) == expected


def test_pool():
    assert pool_of("clip") == "clip"
    assert {pool_of(m) for m in ("text", "image", "video")} == {"main"}


def test_parse_attachments_variants():
    assert parse_attachments(None) == []
    assert parse_attachments("") == []
    assert parse_attachments(json.dumps([PHOTO, "мусор", CLIP])) == [PHOTO, CLIP]
    assert parse_attachments([VIDEO]) == [VIDEO]


def test_attachment_features():
    f = attachment_features(
        [PHOTO, VIDEO, CLIP, {"type": "link"}, {"type": "poll"}, {"type": "podcast"}, {"type": "doc"}]
    )
    assert f["n_attachments"] == 7
    assert f["n_clip"] == 1
    assert f["has_link"] and f["has_poll"] and f["has_audio"] and f["has_doc"]
    assert f["video_duration_s"] == 30
    empty = attachment_features([])
    assert empty["video_duration_s"] is None
    assert not (empty["has_link"] or empty["has_poll"] or empty["has_audio"] or empty["has_doc"])
    assert attachment_features([{"type": "article"}])["has_link"]


def test_text_features_counts():
    text = (
        "Привет, мир! Как дела? Всё ли хорошо?\n"
        "#скидка #новости [club123|Наш клуб] и [id5|Иван] @shop_ru 😀🔥❤\n"
        "Подробнее: https://example.com/a?b=1 и vk.com/wall-1_2"
    )
    f = text_features(text)
    assert f["n_questions"] == 2
    assert f["n_exclamations"] == 1
    assert f["n_hashtags"] == 2
    assert f["n_mentions"] == 3
    assert f["n_emoji"] == 3
    assert f["n_urls"] == 2
    assert f["n_lines"] == 3
    assert f["text_len"] == len(text)
    assert f["n_words"] == len(text.split()) - 1  # токен «😀🔥❤» — не слово


def test_text_features_edge_cases():
    empty = text_features(None)
    assert empty == {k: 0 for k in empty}
    assert text_features("   ")["text_len"] == 0
    # e-mail — не упоминание; хештег внутри слова — не хештег; «—» не слово
    f = text_features("пишите на mail@example.com, код abc#1 — ок")
    assert f["n_mentions"] == 0
    assert f["n_hashtags"] == 0
    assert f["n_words"] == 6


def test_post_content_row():
    row = post_content_row("Клип дня?", json.dumps([CLIP]), 0, 1)
    assert row["modality"] == "clip"
    assert row["pool"] == "clip"
    assert row["n_questions"] == 1
    assert row["n_clip"] == 1
