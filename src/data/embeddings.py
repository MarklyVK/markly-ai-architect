"""Готовые эмбеддинги и VLM-признаки -> слой enriched (дополнительно к п. 2.2).

Файлы лежат только локально (в git их нет); пути — из переменных окружения / .env:
  EMB_TEXT_DIR       — папка с panel.npy (float32, N x 2048, Qwen3-VL-Embedding-2B)
                       и panel_keys.parquet (vk_owner_id, vk_post_id, community_vk_id, modality);
                       строка i ключей соответствует строке i матрицы.
  MEDIA_FEATURES_DIR — папка с out/vlm/vlm_triggers.parquet (post_id = '<owner>_<post>',
                       16 бинарных VLM-признаков) и out/vlm/humor_pass2.parquet.

Создаёт:
  enriched.post_text_emb_pca  — 32 главные компоненты текстовых эмбеддингов;
  enriched.emb_pca_meta       — доля объяснённой дисперсии каждой компоненты;
  enriched.post_vlm_flags     — VLM-признаки медиа (только status ok / retry_ok).
Подключаются только посты, ключ которых однозначно найден в cleaned.posts.

    python -m src.data.embeddings
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg
import pyarrow.parquet as pq

from src.etl_pipeline import copy_rows, read_df
from src.utils.db import connect, get_env

log = logging.getLogger("embeddings")

N_COMPONENTS = 32
VLM_FLAGS = [
    "face", "people_many", "child", "animal", "food", "text_overlay", "number_in_title",
    "question_in_title", "humor", "surprise", "negative_emotion", "positive_emotion",
    "useful_info", "call_to_share", "brand_logo", "controversy",
]
PC_COLUMNS = [f"pc{i:02d}" for i in range(1, N_COMPONENTS + 1)]

DDL = f"""
CREATE TABLE IF NOT EXISTS enriched.post_text_emb_pca (
    post_key text PRIMARY KEY,
    {", ".join(f"{c} real NOT NULL" for c in PC_COLUMNS)}
);
CREATE TABLE IF NOT EXISTS enriched.emb_pca_meta (
    component text PRIMARY KEY,
    explained_variance_ratio double precision NOT NULL,
    source text NOT NULL
);
CREATE TABLE IF NOT EXISTS enriched.post_vlm_flags (
    post_key text PRIMARY KEY,
    {", ".join(f"{c} smallint" for c in VLM_FLAGS)},
    humor_strict smallint,
    vlm_status text NOT NULL
);
"""


def make_post_key(owner: pd.Series, post: pd.Series) -> pd.Series:
    return owner.astype("int64").astype(str) + "_" + post.astype("int64").astype(str)


def match_keys(keys: pd.Series, known: set[str]) -> pd.Series:
    """Маска строк, чей ключ уникален в файле и есть в cleaned.posts (однозначное соединение)."""
    unique = ~keys.duplicated(keep=False)
    return unique & keys.isin(known)


def pca_fit_transform(x: np.ndarray, n_components: int = N_COMPONENTS) -> tuple[np.ndarray, np.ndarray]:
    """PCA через собственные векторы ковариационной матрицы (без scikit-learn).

    Возвращает (проекции N x k, доля объяснённой дисперсии k). Знак компоненты
    фиксирован: наибольшая по модулю нагрузка положительна.
    """
    x = np.asarray(x, dtype=np.float64)
    mean = x.mean(axis=0)
    xc = x - mean
    cov = (xc.T @ xc) / max(len(x) - 1, 1)
    eigval, eigvec = np.linalg.eigh(cov)
    order = np.argsort(eigval)[::-1][:n_components]
    vals, vecs = eigval[order], eigvec[:, order]
    signs = np.sign(vecs[np.abs(vecs).argmax(axis=0), np.arange(vecs.shape[1])])
    vecs = vecs * np.where(signs == 0, 1, signs)
    ratio = vals / eigval.clip(min=0).sum()
    return xc @ vecs, ratio


def load_text_pca(conn: psycopg.Connection, text_dir: Path, known: set[str]) -> dict:
    keys = pq.read_table(text_dir / "panel_keys.parquet").to_pandas()
    emb = np.load(text_dir / "panel.npy", mmap_mode="r")
    if len(keys) != emb.shape[0]:
        raise ValueError(f"ключей {len(keys)}, строк эмбеддингов {emb.shape[0]}")
    keys["post_key"] = make_post_key(keys["vk_owner_id"], keys["vk_post_id"])
    mask = match_keys(keys["post_key"], known).to_numpy()
    proj, ratio = pca_fit_transform(np.asarray(emb[mask]))
    rows = (
        [k, *map(float, p)] for k, p in zip(keys.loc[mask, "post_key"], proj, strict=True)
    )
    n = copy_rows(conn, "enriched.post_text_emb_pca", ["post_key", *PC_COLUMNS], rows)
    meta = (
        [c, float(r), f"{text_dir.name}/panel.npy"] for c, r in zip(PC_COLUMNS, ratio, strict=True)
    )
    copy_rows(conn, "enriched.emb_pca_meta", ["component", "explained_variance_ratio", "source"], meta)
    conn.commit()
    return {"rows_file": len(keys), "rows_matched": int(mask.sum()), "rows_loaded": n,
            "dim": int(emb.shape[1]), "explained_32": float(ratio.sum())}


def load_vlm(conn: psycopg.Connection, media_dir: Path, known: set[str]) -> dict:
    vlm = pq.read_table(
        media_dir / "out/vlm/vlm_triggers.parquet", columns=["post_id", "status", *VLM_FLAGS]
    ).to_pandas()
    humor_path = media_dir / "out/vlm/humor_pass2.parquet"
    if humor_path.exists():
        humor = pq.read_table(humor_path, columns=["post_id", "humor_strict"]).to_pandas()
        vlm = vlm.merge(humor.drop_duplicates("post_id"), on="post_id", how="left")
    else:
        vlm["humor_strict"] = None
    ok = vlm["status"].isin(["ok", "retry_ok"])
    mask = (match_keys(vlm["post_id"], known) & ok).to_numpy()
    cols = ["post_id", *VLM_FLAGS, "humor_strict", "status"]
    sub = vlm.loc[mask, cols].astype(object).where(vlm.loc[mask, cols].notna(), None)
    rows = ([r[0], *[None if v is None else int(v) for v in r[1:-1]], r[-1]]
            for r in sub.itertuples(index=False, name=None))
    n = copy_rows(conn, "enriched.post_vlm_flags",
                  ["post_key", *VLM_FLAGS, "humor_strict", "vlm_status"], rows)
    conn.commit()
    return {"rows_file": len(vlm), "status_ok": int(ok.sum()), "rows_matched": int(mask.sum()),
            "rows_loaded": n}


def coverage(conn: psycopg.Connection) -> pd.DataFrame:
    """Сколько постов основных меток покрыто эмбеддингами и VLM-признаками."""
    return read_df(conn, """
        WITH l AS (
          SELECT '(А) L>=10' AS task, pool, post_key FROM features.labels_tote WHERE min_likes = 10
          UNION ALL
          SELECT '(Ш) V>=100', pool, post_key FROM features.labels_engagement WHERE min_views = 100
        )
        SELECT l.task, l.pool, count(*) AS n_posts,
               count(t.post_key) AS n_text_emb, count(v.post_key) AS n_vlm,
               count(DISTINCT l.post_key) FILTER (WHERE t.post_key IS NOT NULL AND v.post_key IS NOT NULL)
                 AS n_both
        FROM l
        LEFT JOIN enriched.post_text_emb_pca t ON t.post_key = l.post_key
        LEFT JOIN enriched.post_vlm_flags v ON v.post_key = l.post_key
        GROUP BY 1, 2 ORDER BY 1, 2 DESC""")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Эмбеддинги и VLM-признаки -> enriched")
    parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    text_dir = get_env("EMB_TEXT_DIR")
    media_dir = get_env("MEDIA_FEATURES_DIR")
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(DDL)
        conn.commit()
        known = set(read_df(conn, "SELECT post_key FROM cleaned.posts")["post_key"])
        if text_dir:
            log.info("текстовые эмбеддинги: %s", load_text_pca(conn, Path(text_dir), known))
        else:
            log.warning("EMB_TEXT_DIR не задан — пропуск")
        if media_dir:
            log.info("VLM-признаки: %s", load_vlm(conn, Path(media_dir), known))
        else:
            log.warning("MEDIA_FEATURES_DIR не задан — пропуск")
        log.info("покрытие меток:\n%s", coverage(conn).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
