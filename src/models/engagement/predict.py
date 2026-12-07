"""Инференс модели вовлечённости поста (Ш): модули 2/5 Markly.

Загружает артефакты из models/engagement/v1/ (model.joblib + metadata.json),
проверяет SHA-256 хеш файла модели и точный список 37 допубликационных признаков.

Тестовый прогон на data/samples:
    python -m src.models.engagement.predict
"""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from dataclasses import dataclass
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

from src.models.engagement.common import FEATURE_COLUMNS, compute_binary_metrics

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_MODEL_DIR = REPO_ROOT / "models" / "engagement" / "v1"
DEFAULT_SAMPLES_PATH = REPO_ROOT / "data" / "samples" / "features_labels_sample.csv"


def sha256_file(path: Path) -> str:
    """Вычислить SHA-256 файла модели."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class EngagementPredictor:
    """Обёртка над пайплайном модели с проверкой схемы признаков и порога."""

    model: object
    features: tuple[str, ...]
    threshold: float
    metadata: dict

    def prepare_features(self, data: pd.DataFrame | list[dict] | dict) -> pd.DataFrame:
        """Привести вход к DataFrame и проверить наличие всех 37 признаков."""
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

        return df.loc[:, list(self.features)].copy()

    def predict_proba(self, data: pd.DataFrame | list[dict] | dict) -> np.ndarray:
        """Вернуть вероятности P(y = 1 | x) для каждой строки входа."""
        x = self.prepare_features(data)
        probs = self.model.predict_proba(x)
        return np.asarray(probs[:, 1], dtype=float)

    def predict(self, data: pd.DataFrame | list[dict] | dict) -> pd.DataFrame:
        """Вернуть DataFrame с вероятностью, бинарным прогнозом и рангом вариантов."""
        probs = self.predict_proba(data)
        preds = (probs >= self.threshold).astype(int)
        out = pd.DataFrame({"prob_eng": probs, "pred_eng": preds})
        out["rank"] = out["prob_eng"].rank(ascending=False, method="first").astype(int)
        return out

    def rank_variants(self, variants: pd.DataFrame | list[dict]) -> pd.DataFrame:
        """Отранжировать вариантные кандидаты поста по убыванию P(y = 1)."""
        base = pd.DataFrame(variants).copy() if isinstance(variants, list) else variants.copy()
        scored = self.predict(base)
        base["prob_eng"] = scored["prob_eng"].to_numpy()
        base["pred_eng"] = scored["pred_eng"].to_numpy()
        base["rank"] = scored["rank"].to_numpy()
        return base.sort_values("rank", kind="mergesort").reset_index(drop=True)


def load_predictor(model_dir: Path | str = DEFAULT_MODEL_DIR) -> EngagementPredictor:
    """Загрузить model.joblib и metadata.json с проверкой SHA-256 и списка признаков."""
    mdir = Path(model_dir)
    meta_path = mdir / "metadata.json"
    if not meta_path.exists():
        raise FileNotFoundError(f"Не найден файл метаданных: {meta_path}")
    metadata = json.loads(meta_path.read_text(encoding="utf-8"))

    model_file = mdir / metadata.get("model_file", "model.joblib")
    if not model_file.exists():
        raise FileNotFoundError(f"Не найден файл модели: {model_file}")

    expected_sha = metadata.get("model_sha256")
    actual_sha = sha256_file(model_file)
    if not expected_sha or actual_sha != expected_sha:
        raise ValueError(
            f"Контрольная сумма SHA-256 модели не совпадает: "
            f"ожидалось {expected_sha}, получено {actual_sha}"
        )

    meta_features = tuple(metadata.get("features", ()))
    if meta_features != FEATURE_COLUMNS:
        raise ValueError(
            f"Список признаков в metadata.json не совпадает со схемой ({len(meta_features)} vs {len(FEATURE_COLUMNS)})"
        )

    model = joblib.load(model_file)
    threshold = float(metadata.get("threshold", 0.5))
    return EngagementPredictor(
        model=model,
        features=meta_features,
        threshold=threshold,
        metadata=metadata,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Тестовый прогноз вовлечённости на data/samples")
    parser.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
    parser.add_argument("--samples", type=Path, default=DEFAULT_SAMPLES_PATH)
    args = parser.parse_args(argv)

    predictor = load_predictor(args.model_dir)
    df = pd.read_csv(args.samples)
    main_df = df[(df["pool"] == "main") & df["y_eng_v100"].notna()].copy()
    main_df["y_eng"] = main_df["y_eng_v100"].astype(int)

    one_row = main_df.iloc[[0]]
    ten_rows = main_df.iloc[:10]
    predictor.predict_proba(one_row)  # прогрев

    t0 = time.perf_counter()
    for _ in range(50):
        predictor.predict_proba(one_row)
    ms_one = (time.perf_counter() - t0) / 50 * 1000

    t0 = time.perf_counter()
    for _ in range(50):
        predictor.predict_proba(ten_rows)
    ms_ten = (time.perf_counter() - t0) / 50 * 1000

    probs = predictor.predict_proba(main_df)
    metrics = compute_binary_metrics(main_df["y_eng"], probs, threshold=predictor.threshold)
    print(f"Модель: {predictor.metadata['model_name']} (sha256={predictor.metadata['model_sha256'][:12]}...)")
    print(f"Выборка main из samples: {len(main_df)} строк, доля y=1 = {metrics['base_rate']:.4f}")
    print(f"Метрики на smoke-sample: ROC AUC={metrics['roc_auc']:.4f}, PR AUC={metrics['pr_auc']:.4f}, Brier={metrics['brier']:.4f}")
    print(f"Латентность: 1 пост = {ms_one:.2f} мс, 10 вариантов = {ms_ten:.2f} мс")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
