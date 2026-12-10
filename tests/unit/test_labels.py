"""Правила меток (А) и (Ш) на синтетике (src/features/labels.py)."""

import pandas as pd
import pytest

from src.features.labels import is_above, label_engagement, label_tote


def make_posts(community, likes, reposts, views=None, pool="main", **flags):
    n = len(likes)
    return pd.DataFrame(
        {
            "post_key": [f"{community}_{pool}_{i}" for i in range(n)],
            "community_key": community,
            "pool": pool,
            "likes": likes,
            "reposts": reposts,
            "views": views if views is not None else [1000] * n,
            "is_repost": flags.get("is_repost", [False] * n),
            "marked_as_ads": flags.get("marked_as_ads", [False] * n),
        }
    )


def y_of(res):
    return res.sort_values("post_key")["y"].tolist()


def test_strict_inequality_and_ties():
    # R/L = 0.0, 0.1, ..., 0.9 (10 постов): медиана 0.45 -> пять единиц
    df = make_posts("c1", [10] * 10, list(range(10)))
    res = label_tote(df, min_likes=10)
    assert res["group_median"].iloc[0] == pytest.approx(0.45)
    assert res.set_index("reposts")["y"].to_dict() == {i: int(i >= 5) for i in range(10)}


def test_values_equal_to_median_get_zero():
    # нечётное число (11): медиана — само значение 0.2; три поста с 0.2 -> 0
    reposts = [0, 1, 1, 2, 2, 2, 3, 3, 4, 5, 6]
    df = make_posts("c1", [10] * 11, reposts)
    res = label_tote(df, min_likes=10)
    assert res["group_median"].iloc[0] == pytest.approx(0.2)
    assert res[res["reposts"] == 2]["y"].tolist() == [0, 0, 0]
    assert res["y"].sum() == 5  # 3, 3, 4, 5, 6


def test_all_equal_gives_all_zero():
    df = make_posts("c1", [20] * 12, [0] * 12)  # медиана 0, у всех R = 0
    res = label_tote(df, min_likes=10)
    assert res["y"].sum() == 0


def test_float_noise_tie_is_zero():
    ratio = pd.Series([0.1 + 0.2])
    median = pd.Series([0.3])
    assert not is_above(ratio, median).iloc[0]
    assert is_above(pd.Series([0.3000001]), median).iloc[0]


def test_threshold_applied_before_median():
    # 10 постов с L=10 и 5 постов с L=5 (у них большие R/L): последние не входят
    df = pd.concat(
        [
            make_posts("c1", [10] * 10, list(range(10))),
            make_posts("c1", [5] * 5, [5] * 5).assign(post_key=lambda d: d["post_key"] + "x"),
        ]
    )
    res = label_tote(df, min_likes=10)
    assert len(res) == 10
    assert res["group_median"].iloc[0] == pytest.approx(0.45)
    res5 = label_tote(df, min_likes=5)
    assert len(res5) == 15


def test_small_communities_excluded():
    df = pd.concat(
        [make_posts("big", [10] * 10, list(range(10))), make_posts("small", [10] * 9, [1] * 9)]
    )
    res = label_tote(df, min_likes=10, min_posts=10)
    assert set(res["community_key"]) == {"big"}
    res_all = label_tote(df, min_likes=10, min_posts=1)
    assert set(res_all["community_key"]) == {"big", "small"}


def test_pools_are_separate():
    main = make_posts("c1", [10] * 10, [1] * 10)
    clip = make_posts("c1", [10] * 10, list(range(10)), pool="clip")
    res = label_tote(pd.concat([main, clip]), min_likes=10)
    med = res.groupby("pool")["group_median"].first()
    assert med["main"] == pytest.approx(0.1)
    assert med["clip"] == pytest.approx(0.45)


def test_reposts_and_ads_excluded():
    flags = {"is_repost": [True] + [False] * 10, "marked_as_ads": [False, True] + [False] * 9}
    df = make_posts("c1", [10] * 11, list(range(11)), **flags)
    assert len(label_tote(df, min_likes=10, min_posts=1)) == 9
    assert len(label_tote(df, min_likes=10, min_posts=1, exclude_reposts_ads=False)) == 11


def test_engagement_rule_and_null_views():
    views = [None, 50] + [100 * (i + 1) for i in range(10)]
    likes = [5, 5] + [10] * 10
    df = make_posts("c1", likes, [0] * 12, views=views)
    res = label_engagement(df, min_views=100)
    assert len(res) == 10  # V IS NULL и V < 100 не входят
    # L/V = 10/100 ... 10/1000 убывает: выше медианы — первые пять
    assert res.sort_values("views")["y"].tolist() == [1] * 5 + [0] * 5


def dup_posts():
    """10 уникальных постов и три копии одного текста (A — первая, B и C — с большими V)."""
    base = make_posts("c1", [10] * 10, list(range(10))).assign(dup_key=None, published_at=range(10))
    copies = make_posts("c1", [20, 30, 40], [20, 3, 4], views=[500, 2000, 2000])
    copies = copies.assign(
        post_key=["A", "B", "C"], dup_key="t", published_at=[20, 21, 22]
    )
    return pd.concat([base, copies], ignore_index=True)


@pytest.mark.parametrize(
    ("mode", "kept", "likes", "reposts", "copies"),
    [("max", "C", 40, 4, 3), ("first", "A", 20, 20, 3), ("sum", "A", 90, 27, 3)],
)
def test_dedup_modes(mode, kept, likes, reposts, copies):
    res = label_tote(dup_posts(), min_likes=10, dedup_mode=mode).set_index("post_key")
    assert len(res) == 11
    assert [k for k in ("A", "B", "C") if k in res.index] == [kept]
    assert res.loc[kept, ["likes", "reposts", "n_copies"]].tolist() == [likes, reposts, copies]


def test_dedup_keep_all_and_default():
    assert len(label_tote(dup_posts(), min_likes=10, dedup_mode="keep_all")) == 13
    assert len(label_tote(dup_posts(), min_likes=10)) == 11  # (А): по умолчанию max
    eng = label_engagement(dup_posts(), min_views=100)  # (Ш): поведение не меняется
    assert len(eng) == 13
    with pytest.raises(ValueError, match="dedup_mode"):
        label_tote(dup_posts(), dedup_mode="median")


def test_dedup_recomputes_median_and_ignores_empty_text():
    df = dup_posts()
    med = {m: label_tote(df, dedup_mode=m)["group_median"].iloc[0]
           for m in ("max", "first", "sum", "keep_all")}
    assert med["first"] != med["max"]
    assert len(label_tote(df.assign(dup_key=None), dedup_mode="max")) == 13
