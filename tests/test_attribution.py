from datetime import date

import pytest

from lehner_finance.attribution import attribute


def test_attribution_matches_a_hand_calculation():
    d1, d2 = date(2025, 1, 2), date(2025, 1, 3)
    rows = [
        {"session_day": d1, "sector": "A", "ret": 0.10, "desk_w": 0.75, "bench_w": 0.5},
        {"session_day": d1, "sector": "B", "ret": -0.02, "desk_w": 0.25, "bench_w": 0.5},
        {"session_day": d2, "sector": "A", "ret": -0.10, "desk_w": 0.75, "bench_w": 0.5},
        {"session_day": d2, "sector": "B", "ret": 0.04, "desk_w": 0.25, "bench_w": 0.5},
    ]
    result = attribute(rows, 100.0)
    # Day 1: desk +7.0%, benchmark +4.0%. Day 2: desk -6.5%, benchmark -3.0%.
    assert result.desk_values == pytest.approx([107.0, 100.045])
    assert result.benchmark_values == pytest.approx([104.0, 100.88])
    # A: (7.5 - 5) + (-8.025 + 5.2);  B: (-0.5 + 1) + (1.07 - 2.08)
    assert result.by_sector() == pytest.approx({"A": -0.325, "B": -0.51})
    assert result.gap == pytest.approx(-0.835)


def test_gold_row_calculations(spark, demo):
    gold = spark.table(demo.table("portfolio_gold")).collect()
    assert len(gold) == 1500
    for r in gold:
        assert r["active_weight"] == pytest.approx(r["desk_w"] - r["bench_w"])
        assert r["portfolio_ret"] == pytest.approx(r["ret"] * r["desk_w"])
        assert r["benchmark_ret"] == pytest.approx(r["ret"] * r["bench_w"])
        assert r["active_ret"] == pytest.approx(r["portfolio_ret"] - r["benchmark_ret"])


def test_sector_attribution_columns(spark, demo):
    rows = spark.table(demo.table("sector_attribution")).collect()
    assert len(rows) == 6
    for r in rows:
        assert r["active_contribution"] == pytest.approx(
            r["portfolio_contribution"] - r["benchmark_contribution"]
        )
        assert r["active_pnl"] == pytest.approx(r["active_contribution"] * 1_000_000)
