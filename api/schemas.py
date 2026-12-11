"""Pydantic models for the ml-service v1 contract."""

from datetime import datetime
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_AUDIENCE_ITEMS = 1000
MAX_POST_ITEMS = 50
MOSCOW = ZoneInfo("Europe/Moscow")

Modality = Literal["text", "image", "video", "clip"]
Probability = Annotated[float, Field(ge=0, le=1)]


class InputModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")


class Community(InputModel):
    id: str
    text: str


class AudienceRequest(InputModel):
    items: list[Community] = Field(min_length=1, max_length=MAX_AUDIENCE_ITEMS)


class Post(InputModel):
    id: str
    text: str
    modality: Modality
    has_link: bool
    published_at: datetime
    community_size: Annotated[int, Field(ge=0)] | None

    @field_validator("published_at", mode="before")
    @classmethod
    def parse_publication_time(cls, value: object) -> datetime:
        if not isinstance(value, str) or not any(sep in value for sep in ("T", "t", " ")):
            raise ValueError("published_at must be an ISO-8601 datetime")
        try:
            published_at = datetime.fromisoformat(value)
            if published_at.tzinfo is None:
                return published_at.replace(tzinfo=MOSCOW)
            return published_at.astimezone(MOSCOW)
        except (ValueError, OverflowError) as error:
            raise ValueError("published_at must be an ISO-8601 datetime") from error


class PostsRequest(InputModel):
    items: list[Post] = Field(min_length=1, max_length=MAX_POST_ITEMS)


class AudienceResult(BaseModel):
    id: str
    score: Probability
    label: Literal[0, 1]
    uncertain: bool


class PostResult(BaseModel):
    id: str
    engagement: Probability
    share_motive: Probability


class AudienceResponse(BaseModel):
    model: Literal["target_audience"]
    version: str
    items: list[AudienceResult]


class PostModelVersions(BaseModel):
    engagement: str
    share_motive: str


class PostsResponse(BaseModel):
    items: list[PostResult]
    versions: PostModelVersions


class HealthResponse(BaseModel):
    status: Literal["ok"]


class ModelInfo(BaseModel):
    name: Literal["target_audience", "engagement", "share_motive"]
    version: str
    trained_at: str
    metrics: dict
