"""Вспомогательные функции: .env, загрузчик, выборка, эмбеддинги, отчёт."""

import json

import numpy as np
import pandas as pd
import pytest

from src.data import control_report, embeddings, export_samples, load_raw
from src.utils import db


def test_read_env_file_and_get_env(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("# комментарий\nA=1\nB = 'два'\n\nBROKEN\nC=\n", encoding="utf-8")
    assert db.read_env_file(env) == {"A": "1", "B": "два", "C": ""}
    assert db.read_env_file(tmp_path / "нет") == {}
    monkeypatch.delenv("A", raising=False)
    assert db.get_env("A", env_file=env) == "1"
    assert db.get_env("C", "по умолчанию", env_file=env) == "по умолчанию"
    monkeypatch.setenv("A", "из окружения")
    assert db.get_env("A", env_file=env) == "из окружения"


def test_dsn_from_env(monkeypatch):
    for k in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        monkeypatch.setenv(k, "x")
    monkeypatch.setenv("POSTGRES_PORT", "5999")
    assert "port=5999" in db.dsn_from_env()
    monkeypatch.setattr(db, "get_env", lambda name, default=None, env_file=None: default)
    with pytest.raises(RuntimeError):
        db.dsn_from_env()


def test_loader_helpers(tmp_path):
    f = tmp_path / "a.bin"
    f.write_bytes(b"abc")
    assert load_raw.file_sha256(f) == (
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )
    assert load_raw.clean_value("a\x00b") == "ab"
    assert load_raw.clean_value(5) == 5
    assert load_raw.read_manifest(tmp_path) == {}
    (tmp_path / "manifest.json").write_text(json.dumps({"rows": {"posts": 3}}))
    assert load_raw.read_manifest(tmp_path)["rows"]["posts"] == 3
    assert set(load_raw.FILE_TO_TABLE) == set(load_raw.FILE_TO_MANIFEST_KEY)


def test_hash_id_and_anonymize():
    h1 = export_samples.hash_id("-1_2", "соль", "post")
    assert h1 == export_samples.hash_id("-1_2", "соль", "post")
    assert h1 != export_samples.hash_id("-1_2", "другая", "post")
    assert h1 != export_samples.hash_id("-1_2", "соль", "community")
    assert len(h1) == 16
    with pytest.raises(ValueError):
        export_samples.hash_id("x", "", "post")
    df = pd.DataFrame({"post_key": ["-1_2"], "community_key": ["1"], "log_members": [10.123]})
    out = export_samples.anonymize(df, "соль")
    assert list(out.columns) == ["post_hash", "community_hash", "log_members"]
    assert out["log_members"].iloc[0] == 10.1


def test_pca_and_keys():
    rng = np.random.default_rng(0)
    x = rng.normal(size=(500, 6)) * np.array([10, 5, 1, 0.5, 0.1, 0.1])
    proj, ratio = embeddings.pca_fit_transform(x, n_components=3)
    assert proj.shape == (500, 3)
    assert ratio[0] > ratio[1] > ratio[2]
    assert 0.95 < ratio.sum() <= 1.0
    assert np.allclose(proj.mean(axis=0), 0, atol=1e-9)
    keys = embeddings.make_post_key(pd.Series([-1, -1, -2]), pd.Series([5, 5, 7]))
    assert keys.tolist() == ["-1_5", "-1_5", "-2_7"]
    mask = embeddings.match_keys(keys, {"-1_5", "-2_7"})
    assert mask.tolist() == [False, False, True]  # дубликат ключа — не однозначно


def test_report_formatting():
    assert control_report._fmt(1234567) == "1 234 567"
    assert control_report._fmt(None) == "—"
    assert control_report._fmt(49.126, 2) == "49,13"
    assert "OK" in control_report._diff(100, 100)
    assert "0,5" in control_report._diff(110, 100)
    assert control_report._diff(1, None) == "—"
