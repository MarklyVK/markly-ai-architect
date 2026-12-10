"""Инференс модели (А) «мотив поделиться» (модуль 4 TOTE).

Загружает models/tote_share_motive/v1/ (model.joblib + metadata.json), проверяет SHA-256 файла
и список признаков. Интерфейс — как у src.models.engagement.predict.

Тестовый прогон на data/samples:
    python -m src.models.tote_share_motive.predict
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import time
import warnings
from dataclasses import dataclass
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

from src.models.tote_share_motive.common import CAT_FEATURES, FEATURE_COLUMNS

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_MODEL_DIR = REPO_ROOT / "models" / "tote_share_motive" / "v1"
DEFAULT_SAMPLES_PATH = REPO_ROOT / "data" / "samples" / "features_labels_sample.csv"


@dataclass
class ToteSharePredictor:
    """Пайплайн модели с проверкой входных признаков и порогом решения."""

    model: object
    features: tuple[str, ...]
    threshold: float
    metadata: dict

    def prepare_features(self, data: pd.DataFrame | list[dict] | dict) -> pd.DataFrame:
        """Привести вход к DataFrame с признаками модели в нужном порядке."""
        if isinstance(data, dict):
            df = pd.DataFrame([data])
        elif isinstance(data, list):
            df = pd.DataFrame(data)
        elif isinstance(data, pd.DataFrame):
            df = data
        else:
            raise TypeError(f"Ожидался DataFrame, dict или list[dict], получено: {type(data)!r}")
        missing = [c for c in self.features if c not in df.columns]
        if missing:
            raise ValueError(f"Отсутствуют обязательные признаки ({len(missing)}): {missing}")
        x = df.loc[:, list(self.features)].copy()
        for col in self.features:
            if col not in CAT_FEATURES:
                x[col] = pd.to_numeric(x[col]).astype("float64")
        # one-hot часа и дня недели обучен на целых значениях
        for col in ("publish_hour", "publish_dow"):
            x[col] = x[col].astype("int64")
        return x

    def predict_proba(self, data: pd.DataFrame | list[dict] | dict) -> np.ndarray:
        """P(y = 1): R/L поста выше медианы своего сообщества."""
        x = self.prepare_features(data)
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="X does not have valid feature names")
            return np.asarray(self.model.predict_proba(x)[:, 1], dtype=float)

    def predict(self, data: pd.DataFrame | list[dict] | dict) -> pd.DataFrame:
        """Вероятность, бинарный прогноз и ранг варианта."""
        probs = self.predict_proba(data)
        out = pd.DataFrame(
            {"prob_share": probs, "pred_share": (probs >= self.threshold).astype(int)}
        )
        out["rank"] = out["prob_share"].rank(ascending=False, method="first").astype(int)
        return out

    def rank_variants(self, variants: pd.DataFrame | list[dict]) -> pd.DataFrame:
        """Отсортировать варианты поста по убыванию P(y = 1)."""
        base = pd.DataFrame(variants).copy()
        scored = self.predict(base)
        for col in scored.columns:
            base[col] = scored[col].to_numpy()
        return base.sort_values("rank", kind="mergesort").reset_index(drop=True)

    def explain(self, data: pd.DataFrame | list[dict] | dict) -> pd.DataFrame:
        """Вклад каждого признака в логит прогноза (TreeSHAP из LightGBM) по строкам входа."""
        x = self.prepare_features(data)
        prep, clf = self.model.named_steps["prep"], self.model.named_steps["clf"]
        contrib = clf.booster_.predict(np.asarray(prep.transform(x)), pred_contrib=True)[:, :-1]
        names = [n.split("__", 1)[1] for n in prep.get_feature_names_out()]
        source = [
            next((f for f in self.features if n == f or n.startswith(f + "_") and
                  f in (*CAT_FEATURES, "publish_hour", "publish_dow")), n)
            for n in names
        ]
        out = pd.DataFrame(contrib, columns=source).T.groupby(level=0, sort=False).sum().T
        return out.reset_index(drop=True)


def sha256_file(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load_predictor(model_dir: Path | str = DEFAULT_MODEL_DIR) -> ToteSharePredictor:
    """Загрузить модель с проверкой SHA-256 и списка признаков."""
    mdir = Path(model_dir)
    metadata = json.loads((mdir / "metadata.json").read_text(encoding="utf-8"))
    payload = (mdir / metadata.get("model_file", "model.joblib")).read_bytes()
    actual = hashlib.sha256(payload).hexdigest()
    if actual != metadata.get("model_sha256"):
        raise ValueError(f"Контрольная сумма SHA-256 модели не совпадает: получено {actual}")
    features = tuple(metadata.get("features", ()))
    if features != FEATURE_COLUMNS:
        raise ValueError(
            f"Список признаков в metadata.json не совпадает со схемой "
            f"({len(features)} vs {len(FEATURE_COLUMNS)})"
        )
    return ToteSharePredictor(
        model=joblib.load(io.BytesIO(payload)),
        features=features,
        threshold=float(metadata.get("threshold", 0.5)),
        metadata=metadata,
    )


def measure_latency(predictor: ToteSharePredictor, rows: pd.DataFrame, repeat: int = 50):
    """Среднее время (мс) прогноза для 1 поста и для 10 вариантов."""
    result = []
    for batch in (rows.iloc[:1], rows.iloc[:10]):
        predictor.predict_proba(batch)  # прогрев
        t0 = time.perf_counter()
        for _ in range(repeat):
            predictor.predict_proba(batch)
        result.append((time.perf_counter() - t0) / repeat * 1000)
    return result[0], result[1]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Тестовый прогноз мотива на data/samples")
    parser.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
    parser.add_argument("--samples", type=Path, default=DEFAULT_SAMPLES_PATH)
    args = parser.parse_args(argv)

    predictor = load_predictor(args.model_dir)
    df = pd.read_csv(args.samples)
    df = df[(df["pool"] == "main") & df["y_tote_l10"].notna()]
    probs = predictor.predict_proba(df)
    one, ten = measure_latency(predictor, df)
    print(f"Модель: {predictor.metadata['model_name']}, строк из samples: {len(df)}")
    print(f"Средняя P(y=1) = {probs.mean():.3f}, min {probs.min():.3f}, max {probs.max():.3f}")
    print(f"Латентность: 1 пост = {one:.2f} мс, 10 вариантов = {ten:.2f} мс")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
