"""Интеграция с PostgreSQL: загрузка raw -> ETL -> метки; функции меток на data/samples.

Нужен TEST_DATABASE_URL (см. conftest.py); без него тесты пропускаются.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import etl_pipeline
from src.data import control_report, embeddings, export_samples, load_raw
from src.features.labels import label_engagement, label_tote
from src.utils.db import REPO_ROOT, SQL_DIR, run_sql_file

from .conftest import make_panel

SAMPLE = REPO_ROOT / "data" / "samples" / "features_labels_sample.csv"


def scalar(conn, query, params=None):
    with conn.cursor() as cur:
        cur.execute(query, params)
        return cur.fetchone()[0]


@pytest.fixture
def loaded(pg_conn, tmp_path):
    """Синтетическая выгрузка загружена в raw и прогнан весь ETL."""
    export_dir, expected = make_panel(tmp_path)
    report = load_raw.load_all(pg_conn, export_dir)
    etl_pipeline.run(pg_conn)
    return pg_conn, export_dir, expected, report


def test_load_raw_matches_manifest_and_is_idempotent(loaded):
    conn, export_dir, expected, report = loaded
    assert report["posts"]["rows_table"] == report["posts"]["rows_manifest"] == expected["posts"]
    assert report["post_snapshots"]["rows_table"] == expected["snapshots"]
    # повторный запуск без изменений — пропуск; с --force — перезаливка без дублей
    load_raw.load_all(conn, export_dir)
    load_raw.load_all(conn, export_dir, force=True)
    assert scalar(conn, "SELECT count(*) FROM raw.posts") == expected["posts"]
    assert scalar(conn, "SELECT count(*) FROM raw.load_log WHERE table_name = 'posts'") == 2


def test_cleaned_layer(loaded):
    conn, _, expected, _ = loaded
    assert scalar(conn, "SELECT count(*) FROM cleaned.posts") == expected["mature"]
    assert scalar(conn, "SELECT count(*) FROM cleaned.posts WHERE post_key IN "
                        "('-1001_300', '-1001_301')") == 0
    # итоговые значения — из последнего (старшего) замера
    row = scalar(conn, "SELECT row(views, likes, reposts) FROM cleaned.posts "
                       "WHERE post_key = '-1001_105'")
    assert row == ("6000", "10", "5")
    assert scalar(conn, "SELECT flag_dup_text FROM cleaned.posts WHERE post_key = '-1001_204'")
    assert not scalar(conn, "SELECT flag_dup_text FROM cleaned.posts WHERE post_key = '-1001_100'")
    assert scalar(conn, "SELECT flag_views_null FROM cleaned.posts WHERE post_key = '-1001_205'")
    mods = dict(etl_pipeline.read_df(
        conn, "SELECT post_key, modality FROM cleaned.posts").itertuples(index=False))
    assert mods["-1001_203"] == "clip" and mods["-1002_10"] == "video"
    assert mods["-1001_205"] == "text" and mods["-1001_100"] == "image"
    rep = dict(etl_pipeline.read_df(
        conn, "SELECT step_order, n_posts FROM cleaned.cleaning_report").itertuples(index=False))
    assert rep[1] == expected["posts"] and rep[4] == 1 and rep[5] == 1
    assert rep[6] == expected["mature"]


def test_features_have_no_label_leakage(loaded):
    conn, *_ = loaded
    cols = set(etl_pipeline.read_df(conn, "SELECT * FROM features.post_features LIMIT 1").columns)
    assert not cols & {"views", "likes", "reposts", "comments", "text"}
    f = etl_pipeline.read_df(conn, "SELECT * FROM features.post_features").set_index("post_key")
    assert pd.isna(f.loc["-1001_100", "hours_since_prev_post"])
    assert f.loc["-1001_101", "hours_since_prev_post"] == pytest.approx(24)
    assert f.loc["-1001_101", "n_posts_prev_7d"] == 1
    assert f.loc["-1001_100", "size_bucket_ord"] == 1
    assert f.loc["-1001_203", "mod_clip"] == 1
    h = etl_pipeline.read_df(conn, "SELECT * FROM enriched.post_community_history")
    h = h.set_index("post_key")
    assert h.loc["-1001_100", "past_n_posts"] == 0
    assert h.loc["-1001_111", "past_n_posts"] == 6  # дни 0..4, без репоста и рекламы
    assert scalar(conn, "SELECT count(*) FROM enriched.community_stats") == 2


def test_labels_on_synthetic(loaded):
    conn, *_ = loaded
    tote = etl_pipeline.read_df(conn, "SELECT * FROM features.labels_tote WHERE min_likes = 10")
    assert len(tote) == 13 and set(tote["pool"]) == {"main"}
    assert tote["community_median"].iloc[0] == pytest.approx(0.5)
    assert tote["y_tote"].sum() == 6  # R/L = 0.6 ... 1.1
    eng = etl_pipeline.read_df(
        conn, "SELECT * FROM features.labels_engagement WHERE min_views = 100")
    assert len(eng) == 14 and eng["y_eng"].sum() == 7
    assert "-1001_205" not in set(eng["post_key"])  # V IS NULL — не в (Ш)
    # пересчёт при другом пороге и повторное заполнение без дублей
    assert scalar(conn, "SELECT features.fn_fill_labels_tote(10)") == 13
    assert scalar(conn, "SELECT count(*) FROM features.labels_tote WHERE min_likes = 10") == 13
    # без исключений и без минимума постов: + репост, реклама, клип и 5 постов сообщества B
    assert scalar(conn, "SELECT count(*) FROM features.fn_label_tote(10, 1, false)") == 21
    assert scalar(conn, "SELECT count(*) FROM features.v_train_tote") == 13


def test_embeddings_samples_and_report(loaded, tmp_path, monkeypatch):
    conn, *_ = loaded
    with conn.cursor() as cur:
        cur.execute(embeddings.DDL)
    known = set(etl_pipeline.read_df(conn, "SELECT post_key FROM cleaned.posts")["post_key"])
    text_dir = tmp_path / "emb"
    text_dir.mkdir()
    keys = pd.DataFrame({"vk_owner_id": [-1001] * 12 + [-9], "vk_post_id": [*range(100, 112), 1]})
    pq.write_table(pa.Table.from_pandas(keys), text_dir / "panel_keys.parquet")
    np.save(text_dir / "panel.npy", np.random.default_rng(1).normal(size=(13, 40)).astype("f4"))
    res = embeddings.load_text_pca(conn, text_dir, known)
    assert res["rows_matched"] == 12 and res["rows_loaded"] == 12
    media_dir = tmp_path / "media"
    (media_dir / "out/vlm").mkdir(parents=True)
    vlm = pd.DataFrame({"post_id": ["-1001_100", "-1001_101", "-5_5"],
                        "status": ["ok", "error", "ok"],
                        **{f: [1, 0, 1] for f in embeddings.VLM_FLAGS}})
    pq.write_table(pa.Table.from_pandas(vlm), media_dir / "out/vlm/vlm_triggers.parquet")
    assert embeddings.load_vlm(conn, media_dir, known)["rows_loaded"] == 1
    cov = embeddings.coverage(conn)
    assert cov["n_text_emb"].sum() > 0

    sample = export_samples.anonymize(export_samples.build_sample(conn, n_rows=10), "соль")
    assert len(sample) == 10
    assert not set(sample.columns) & {"post_key", "community_key", "published_at", "text"}

    monkeypatch.setattr(control_report, "CHECKS", control_report.CHECKS[:2]
                        + [c for c in control_report.CHECKS if c.pool == "all"][:1])
    text = control_report.build_report(conn)
    assert "Расхождений" in text and "| tote, порог 10 | 13 | 0 |" in text


def _load_sample_into_label_input(conn) -> pd.DataFrame:
    for name in ("schema.sql", "layers.sql", "feature_store.sql"):
        run_sql_file(conn, SQL_DIR / name)
    counts = {c: "Int64" for c in ("views", "likes", "reposts", "comments")}
    df = pd.read_csv(SAMPLE, dtype=counts)
    df = df.rename(columns={"post_hash": "post_key", "community_hash": "community_key"})
    cols = ["post_key", "community_key", "pool", "modality", "views", "likes", "reposts",
            "comments", "is_repost", "marked_as_ads", "flag_dup_text", "flag_outlier_views"]
    rows = (
        [None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in r]
        for r in df[cols].itertuples(index=False, name=None)
    )
    etl_pipeline.copy_rows(conn, "features.label_input", cols, rows)
    conn.commit()
    return df


@pytest.mark.parametrize("mode", ["max", "first", "sum", "keep_all"])
def test_dedup_modes_sql_matches_python(pg_conn, mode):
    for name in ("schema.sql", "layers.sql", "feature_store.sql"):
        run_sql_file(pg_conn, SQL_DIR / name)
    rng = np.random.default_rng(7)
    n = 200
    df = pd.DataFrame({
        "post_key": [f"p{i:03d}" for i in range(n)],
        "community_key": rng.choice(["a", "b"], n),
        "pool": "main",
        "modality": "image",
        "views": rng.integers(1, 20, n) * 100,
        "likes": rng.integers(5, 60, n),
        "reposts": rng.integers(0, 30, n),
        "comments": 0,
        "is_repost": False,
        "marked_as_ads": False,
        "flag_dup_text": False,
        "flag_outlier_views": False,
        "dup_key": [f"t{i}" if i < 40 else None for i in rng.integers(0, 90, n)],
        "published_at": pd.Timestamp("2026-01-01", tz="UTC")
        + pd.to_timedelta(rng.permutation(n), unit="h"),
    })
    rows = ([v.item() if hasattr(v, "item") else v for v in r]
            for r in df.itertuples(index=False, name=None))
    etl_pipeline.copy_rows(pg_conn, "features.label_input", list(df.columns), rows)
    sql_df = etl_pipeline.read_df(
        pg_conn,
        "SELECT post_key, y_tote, likes, reposts, n_copies "
        "FROM features.fn_label_tote(10, 10, true, %s)",
        (mode,),
    )
    ref = label_tote(df, 10, dedup_mode=mode)
    merged = ref.merge(sql_df, on="post_key", how="outer", suffixes=("", "_sql"))
    assert len(merged) == len(ref) == len(sql_df) > 0
    assert (merged["y"] == merged["y_tote"]).all()
    for col in ("likes", "reposts", "n_copies"):
        assert (merged[col] == merged[f"{col}_sql"]).all()


@pytest.mark.skipif(not SAMPLE.exists(), reason="нет data/samples")
@pytest.mark.parametrize("min_posts", [1, 3])
def test_label_functions_on_samples_match_python(pg_conn, min_posts):
    df = _load_sample_into_label_input(pg_conn)
    assert len(df) == 1000
    for thr in (5, 10, 20):
        sql_df = etl_pipeline.read_df(
            pg_conn, "SELECT post_key, y_tote AS y FROM features.fn_label_tote(%s, %s)",
            (thr, min_posts))
        ref = label_tote(df, thr, min_posts)
        merged = ref[["post_key", "y"]].merge(sql_df, on="post_key", how="outer")
        assert len(merged) == len(ref) == len(sql_df)
        assert (merged["y_x"] == merged["y_y"]).all()
    sql_df = etl_pipeline.read_df(
        pg_conn, "SELECT post_key, y_eng AS y FROM features.fn_label_engagement(100, %s)",
        (min_posts,))
    ref = label_engagement(df, 100, min_posts)
    merged = ref[["post_key", "y"]].merge(sql_df, on="post_key", how="outer")
    assert len(sql_df) == len(ref) > 0
    assert (merged["y_x"] == merged["y_y"]).all()
    # функции заполнения хранимых меток идемпотентны
    n1 = scalar(pg_conn, "SELECT features.fn_fill_labels_engagement(100, %s)", (min_posts,))
    n2 = scalar(pg_conn, "SELECT features.fn_fill_labels_engagement(100, %s)", (min_posts,))
    assert n1 == n2 == scalar(pg_conn, "SELECT count(*) FROM features.labels_engagement")
