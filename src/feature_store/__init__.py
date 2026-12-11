"""Online Feature Store (Redis + fallback PostgreSQL) и веб-скрейпинг календаря РФ."""

from src.feature_store.client import (
    FeatureStoreClient,
    get_community_features,
    get_many,
    get_post_features,
)
from src.feature_store.materialize import (
    DEFAULT_FEATURE_VERSION,
    DEFAULT_TTL_SECONDS,
    materialize_all,
    materialize_communities,
    materialize_posts,
)

__all__ = [
    "DEFAULT_FEATURE_VERSION",
    "DEFAULT_TTL_SECONDS",
    "FeatureStoreClient",
    "get_community_features",
    "get_many",
    "get_post_features",
    "materialize_all",
    "materialize_communities",
    "materialize_posts",
]
