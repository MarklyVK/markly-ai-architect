"""Load the verified model artifacts once per application startup."""

import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.models.engagement.predict import load_predictor as load_engagement
from src.models.target_audience.predict import load_model as load_target_audience
from src.models.tote_share_motive.predict import load_predictor as load_tote

MODEL_ROOT = Path(__file__).resolve().parents[1] / "models"
LOADERS = {
    "target_audience": load_target_audience,
    "engagement": load_engagement,
    "share_motive": load_tote,
}


@dataclass(frozen=True)
class LoadedModel:
    predictor: Any
    version: str
    trained_at: str
    metrics: dict
    uncertain_tau: float | None = None


def load_model(name: str, loader: Callable, root: Path = MODEL_ROOT) -> LoadedModel:
    artifact_name = "tote_share_motive" if name == "share_motive" else name
    directory = root / artifact_name / "v1"
    predictor = loader(directory)  # Existing loader checks the artifact SHA-256.
    metadata = getattr(predictor, "metadata", None)
    if metadata is None:
        metadata = json.loads((directory / "metadata.json").read_text(encoding="utf-8"))

    uncertain = metadata.get("uncertain")
    tau = uncertain.get("tau") if isinstance(uncertain, dict) else None
    if name == "target_audience" and tau is None:
        raise ValueError(f"Missing uncertain.tau for {name}")

    version = metadata.get("version")
    if version is None:
        # The post models encode the version in model_name, e.g. engagement_lgbm_v1.
        match = re.search(r"_(v\d+)$", metadata.get("model_name", ""))
        if match is None:
            raise ValueError(f"Missing version for {name}")
        version = match[1]

    metrics = metadata["metrics"] if "metrics" in metadata else metadata["test_metrics"]
    trained_at = metadata["created_at_utc"] if "created_at_utc" in metadata else metadata["date"]
    return LoadedModel(
        predictor, version, trained_at, metrics,
        uncertain_tau=float(tau) if tau is not None else None,
    )
