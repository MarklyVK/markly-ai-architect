"""Map API inputs to the feature schema used to train the post models."""

from math import log, log1p

from api.schemas import Post
from src.features.content import MODALITIES, post_content_row


def uncertain_positions(scores: list[float]) -> set[int]:
    """Flag the closest 10% to 0.5, rounding up and resolving ties by input order."""
    count = (len(scores) + 9) // 10
    positions = sorted(range(len(scores)), key=lambda index: abs(scores[index] - 0.5))
    return set(positions[:count])


def post_features(post: Post) -> dict:
    attachments = []
    n_photo = int(post.modality == "image")
    n_video = int(post.modality in ("video", "clip"))
    if n_photo:
        attachments.append({"type": "photo"})
    if n_video:
        attachments.append({
            "type": "video", "video_type": "short_video" if post.modality == "clip" else "video",
        })
    if post.has_link:
        attachments.append({"type": "link"})

    content = post_content_row(post.text, attachments, n_photo, n_video)
    modality = content["modality"]
    publish_dow = post.published_at.isoweekday()
    return {
        **content,
        **{f"mod_{name}": int(modality == name) for name in MODALITIES},
        "n_photo": n_photo,
        "n_video": n_video,
        "video_duration_s": float("nan"),
        "has_text": int(content["text_len"] > 0),
        "log_text_len": log1p(content["text_len"]),
        "publish_hour": post.published_at.hour,
        "publish_dow": publish_dow,
        "is_weekend": int(publish_dow >= 6),
        "is_repost": 0,
        "marked_as_ads": 0,
        "stratum": "unknown",
        "size_bucket": "unknown",
        "size_bucket_ord": float("nan"),
        "log_members": log(post.community_size) if post.community_size else float("nan"),
        "hours_since_prev_post": float("nan"),
        "n_posts_prev_7d": 0,
        "has_full_7d_history": 0,
    }
