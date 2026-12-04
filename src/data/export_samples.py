"""Обезличенная выборка для data/samples: 1 000 строк признаков и меток.

Без текстов, без точного времени публикации и без исходных id (ln подписчиков округлён до 0,1): ключи поста и
сообщества заменены на sha256 с солью ATTEST_ID_SALT (из .env, в git не попадает).
Строки выбираются случайно (seed 42) из постов, у которых есть хотя бы одна
основная метка: (А) L >= 10 или (Ш) V >= 100.

    python -m src.data.export_samples
"""

from __future__ import annotations

import argparse
import hashlib
import logging
from pathlib import Path

import pandas as pd

from src.etl_pipeline import read_df
from src.utils.db import REPO_ROOT, connect, get_env

log = logging.getLogger("export_samples")

N_ROWS = 1_000
SEED = 42
OUT = REPO_ROOT / "data" / "samples" / "features_labels_sample.csv"
# колонки post_features, которые в выборку не идут (ключи и точное время)
DROP_FEATURE_COLUMNS = {"post_key", "community_key", "published_at"}
LABEL_INPUT_COLUMNS = [
    "pool", "modality", "views", "likes", "reposts", "comments",
    "is_repost", "marked_as_ads", "flag_dup_text", "flag_outlier_views",
]


def hash_id(value: str, salt: str, kind: str) -> str:
    """sha256(соль | вид | значение), первые 16 hex-символов (64 бита)."""
    if not salt:
        raise ValueError("пустая соль: задайте ATTEST_ID_SALT")
    return hashlib.sha256(f"{salt}|{kind}|{value}".encode()).hexdigest()[:16]


def anonymize(df: pd.DataFrame, salt: str) -> pd.DataFrame:
    """Заменить post_key/community_key на хеши; убрать исходные ключи."""
    out = df.copy()
    out.insert(0, "post_hash", [hash_id(v, salt, "post") for v in out.pop("post_key")])
    out.insert(1, "community_hash", [hash_id(v, salt, "community") for v in out.pop("community_key")])
    if "log_members" in out:
        # точное ln(подписчиков) восстанавливает число подписчиков и выдаёт сообщество
        out["log_members"] = out["log_members"].round(1)
    return out


def build_sample(conn, n_rows: int = N_ROWS, seed: int = SEED) -> pd.DataFrame:
    feats = read_df(conn, "SELECT * FROM features.post_features")
    li = read_df(
        conn, f"SELECT post_key, {', '.join(LABEL_INPUT_COLUMNS)} FROM features.label_input"
    )
    lt = read_df(conn, "SELECT post_key, y_tote AS y_tote_l10 FROM features.labels_tote "
                       "WHERE min_likes = 10")
    le = read_df(conn, "SELECT post_key, y_eng AS y_eng_v100 FROM features.labels_engagement "
                       "WHERE min_views = 100")
    labeled = pd.Index(lt["post_key"]).union(pd.Index(le["post_key"]))
    base = li[li["post_key"].isin(labeled)]
    base = base.sample(n=min(n_rows, len(base)), random_state=seed)
    feat_cols = [c for c in feats.columns if c not in DROP_FEATURE_COLUMNS and c not in base]
    df = (
        base.merge(feats[["post_key", "community_key", *feat_cols]], on="post_key", how="left")
        .merge(lt, on="post_key", how="left")
        .merge(le, on="post_key", how="left")
    )
    for col in ("y_tote_l10", "y_eng_v100"):
        df[col] = df[col].astype("Int8")
    cols = ["post_key", "community_key", *LABEL_INPUT_COLUMNS, *feat_cols,
            "y_tote_l10", "y_eng_v100"]
    return df[cols].sort_values("post_key").reset_index(drop=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Выгрузка data/samples")
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    salt = get_env("ATTEST_ID_SALT")
    with connect() as conn:
        sample = anonymize(build_sample(conn), salt or "")
    sample.to_csv(args.out, index=False)
    log.info("записано %d строк, %d колонок -> %s", len(sample), sample.shape[1], args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
