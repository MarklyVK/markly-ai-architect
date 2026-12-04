"""Статистики сообщества «из прошлого» (src/features/history.py): без утечки из будущего."""

import pandas as pd
import pytest

from src.features.history import OUT_COLUMNS, community_history

T0 = pd.Timestamp("2026-10-01", tz="UTC")


def post(key, day, views=1000, likes=10, reposts=1, comments=0, eligible=True, community="c1"):
    return {
        "post_key": key, "community_key": community, "published_at": T0 + pd.Timedelta(days=day),
        "views": views, "likes": likes, "reposts": reposts, "comments": comments,
        "eligible": eligible,
    }


def test_only_posts_older_than_lag_are_used():
    df = pd.DataFrame([
        post("a", 0, likes=10, reposts=1),
        post("b", 1, likes=10, reposts=3),
        post("c", 7, likes=10, reposts=5),   # видит только «a» (ровно 7 сут)
        post("d", 8, likes=10, reposts=9),   # видит «a» и «b»
        post("e", 30, likes=10, reposts=0),  # видит всех предыдущих
    ])
    h = community_history(df).set_index("post_key")
    assert list(h.columns) == OUT_COLUMNS[1:]
    assert h.loc["a", "past_n_posts"] == 0
    assert pd.isna(h.loc["a", "past_median_r_per_l"])
    assert h.loc["c", "past_n_posts"] == 1
    assert h.loc["c", "past_median_r_per_l"] == pytest.approx(0.1)
    assert h.loc["d", "past_n_posts"] == 2
    assert h.loc["d", "past_median_r_per_l"] == pytest.approx(0.2)
    assert h.loc["e", "past_n_posts"] == 4
    assert h.loc["e", "past_median_r_per_l"] == pytest.approx((0.3 + 0.5) / 2)
    assert h.loc["e", "past_mean_rho_l"] == pytest.approx(0.01)


def test_ineligible_and_missing_views_and_other_communities():
    df = pd.DataFrame([
        post("a", 0, views=None),
        post("b", 0, eligible=False, reposts=100),
        post("x", 0, community="c2", reposts=50),
        post("c", 10),
    ])
    h = community_history(df).set_index("post_key")
    assert h.loc["c", "past_n_posts"] == 1          # «b» не годится, «x» — чужое сообщество
    assert pd.isna(h.loc["c", "past_mean_rho_r"])   # у «a» нет просмотров
    assert h.loc["c", "past_mean_r_per_l"] == pytest.approx(0.1)
    assert h.loc["x", "past_n_posts"] == 0
