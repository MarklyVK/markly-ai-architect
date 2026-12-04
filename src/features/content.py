"""Признаки содержания поста, известные до публикации: модальность, вложения, текст.

Чистые функции без БД — их использует ETL (src/etl_pipeline.py) и unit-тесты.
"""

from __future__ import annotations

import json
import re
from typing import Any

MODALITIES = ("clip", "video", "image", "text")
MAIN_POOL_MODALITIES = ("text", "image", "video")

_EMOJI_RE = re.compile(
    "[\U0001f000-\U0001faff"  # пиктограммы, смайлы, флаги, символы и т. п.
    "☀-➿"  # разные символы и dingbats (☀, ❤, ✅ ...)
    "⌀-⏿"  # технические (⌚, ⏰ ...)
    "⬀-⯿]"  # стрелки и звёзды (⭐, ⬆ ...)
)
_HASHTAG_RE = re.compile(r"(?<![\w&])#\w+")
_VK_MENTION_RE = re.compile(r"\[(?:id|club|public|event)\d+\|[^\]\n]*\]")
_AT_MENTION_RE = re.compile(r"(?<![\w.@])@[A-Za-z0-9_.]{2,}")
_URL_RE = re.compile(r"(?:https?://|www\.)\S+|\b(?:vk\.(?:com|cc|ru|me)|t\.me)/\S+", re.IGNORECASE)
_WORD_RE = re.compile(r"\w", re.UNICODE)


def parse_attachments(raw: Any) -> list[dict]:
    """attachments из parquet/БД: JSON-строка, список или None -> список словарей."""
    if raw is None:
        return []
    if isinstance(raw, str):
        raw = json.loads(raw) if raw.strip() else []
    return [a for a in raw if isinstance(a, dict)]


def modality(attachments: list[dict], n_photo: int | None = 0, n_video: int | None = 0) -> str:
    """Модальность поста по приоритету clip -> video -> image -> text.

    clip  — есть вложение type='video' с video_type='short_video';
    video — есть другое видео (или n_video > 0);
    image — есть фото (или n_photo > 0);
    text  — нет ни фото, ни видео.
    """
    has_clip = has_video = has_photo = False
    for a in attachments:
        kind = a.get("type")
        if kind == "video":
            if a.get("video_type") == "short_video":
                has_clip = True
            else:
                has_video = True
        elif kind == "photo":
            has_photo = True
    if has_clip:
        return "clip"
    if has_video or (n_video or 0) > 0:
        return "video"
    if has_photo or (n_photo or 0) > 0:
        return "image"
    return "text"


def pool_of(modality_value: str) -> str:
    """Пул для меток: main (text/image/video) или clip."""
    return "clip" if modality_value == "clip" else "main"


def attachment_features(attachments: list[dict]) -> dict[str, Any]:
    """Флаги и счётчики вложений (всё известно автору до публикации)."""
    types = [a.get("type") for a in attachments]
    durations = [
        a.get("duration")
        for a in attachments
        if a.get("type") == "video" and isinstance(a.get("duration"), (int, float))
    ]
    return {
        "n_attachments": len(attachments),
        "n_clip": sum(
            1 for a in attachments if a.get("type") == "video" and a.get("video_type") == "short_video"
        ),
        "has_link": any(t in ("link", "article") for t in types),
        "has_poll": "poll" in types,
        "has_audio": any(t in ("audio", "podcast") for t in types),
        "has_doc": "doc" in types,
        "video_duration_s": max(durations) if durations else None,
    }


def text_features(text: str | None) -> dict[str, int]:
    """Числовые признаки текста. Сам текст дальше слоя cleaned не идёт."""
    t = text or ""
    stripped = t.strip()
    # «?», «#», «@» внутри ссылок — не вопросы, не хештеги и не упоминания
    no_urls = _URL_RE.sub(" ", t)
    return {
        "text_len": len(stripped),
        "n_words": sum(1 for tok in stripped.split() if _WORD_RE.search(tok)),
        "n_lines": stripped.count("\n") + 1 if stripped else 0,
        "n_emoji": len(_EMOJI_RE.findall(no_urls)),
        "n_hashtags": len(_HASHTAG_RE.findall(no_urls)),
        "n_mentions": len(_VK_MENTION_RE.findall(no_urls)) + len(_AT_MENTION_RE.findall(no_urls)),
        "n_urls": len(_URL_RE.findall(t)),
        "n_questions": no_urls.count("?"),
        "n_exclamations": no_urls.count("!"),
    }


def post_content_row(
    text: str | None, attachments_raw: Any, n_photo: int | None, n_video: int | None
) -> dict[str, Any]:
    """Все признаки содержания одного поста одной записью."""
    atts = parse_attachments(attachments_raw)
    mod = modality(atts, n_photo, n_video)
    return {
        "modality": mod,
        "pool": pool_of(mod),
        **attachment_features(atts),
        **text_features(text),
    }
