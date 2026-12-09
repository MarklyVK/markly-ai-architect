"""Local inference for the target-audience model."""

import argparse
import hashlib
import io
import json
import math
from pathlib import Path

import joblib
from sklearn.feature_extraction.text import TfidfVectorizer

from src.data.vk_groups.load import is_query_word, tokens

ROOT = Path(__file__).resolve().parents[3]
MODEL_DIR = ROOT / "models/target_audience/v1"
SAMPLE = ROOT / "data/samples/target_audience.json"
FEATURES = ("title", "description")
THRESHOLD = 0.5


def masked_text(title: str | None = None, description: str | None = None) -> str:
    return " ".join(
        word for field in (title, description) for word in tokens(field or "")
        if not is_query_word(word)
    )


def feature_digest(feature: str) -> str:
    return hashlib.sha256(feature.encode("utf-8")).hexdigest()


class DigestTfidfVectorizer(TfidfVectorizer):
    """Keep the original TF-IDF indices and IDF without exporting the text vocabulary."""

    def seal_vocabulary(self):
        self.vocabulary_ = {
            feature_digest(feature): index for feature, index in self.vocabulary_.items()
        }
        self.vocabulary_sealed_ = True

    def build_analyzer(self):
        analyze = super().build_analyzer()
        if getattr(self, "vocabulary_sealed_", False):
            return lambda document: (feature_digest(feature) for feature in analyze(document))
        return analyze


class TargetAudienceModel:
    def __init__(self, pipeline, threshold: float):
        self.pipeline = pipeline
        self.threshold = threshold

    def predict(self, title: str | None = None, description: str | None = None) -> dict:
        score = float(self.pipeline.predict_proba([masked_text(title, description)])[0, 1])
        return {"score": score, "prediction": int(score >= self.threshold)}

    def shortlist(self, communities: list[dict]) -> list[int]:
        """Return input positions in score order, resolving ties by input order."""
        scores = [self.predict(**community)["score"] for community in communities]
        size = math.ceil(len(scores) / 5)
        return sorted(range(len(scores)), key=scores.__getitem__, reverse=True)[:size]


def load_model(directory: Path = MODEL_DIR) -> TargetAudienceModel:
    directory = Path(directory)
    metadata = json.loads((directory / "metadata.json").read_text(encoding="utf-8"))
    if metadata["features"] != list(FEATURES):
        raise ValueError(f"Expected model features {list(FEATURES)}")
    if metadata["threshold"] != THRESHOLD:
        raise ValueError(f"Expected model threshold {THRESHOLD}")
    model_bytes = (directory / "model.joblib").read_bytes()
    if hashlib.sha256(model_bytes).hexdigest() != metadata["model_sha256"]:
        raise ValueError("model.joblib SHA-256 mismatch")
    return TargetAudienceModel(joblib.load(io.BytesIO(model_bytes)), metadata["threshold"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", type=Path, default=SAMPLE)
    args = parser.parse_args()
    model = load_model()
    samples = json.loads(args.sample.read_text(encoding="utf-8"))
    print(json.dumps([model.predict(**record) for record in samples], indent=2))


if __name__ == "__main__":
    main()
