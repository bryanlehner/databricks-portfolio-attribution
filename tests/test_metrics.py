import pytest

from lehner_finance.metrics import compound, drawdowns, opening_values


def test_compound_and_opening_values():
    closing = compound([0.10, -0.50], 100.0)
    assert closing == pytest.approx([110.0, 55.0])
    assert opening_values(closing, 100.0) == pytest.approx([100.0, 110.0])


def test_opening_capital_is_the_first_peak():
    assert drawdowns([90.0, 99.0, 120.0, 60.0], 100.0) == pytest.approx([-0.10, -0.01, 0.0, -0.50])


def test_spark_drawdown_counts_a_first_day_loss(spark, demo):
    first = spark.table(demo.table("daily_performance")).orderBy("session_day").first()
    expected = min(0.0, first["portfolio_daily_return"])
    assert first["desk_drawdown"] == pytest.approx(expected)
    assert first["desk_open_value"] == 1_000_000


def test_drawdown_is_never_positive(spark, demo):
    daily = spark.table(demo.table("daily_performance"))
    assert daily.where("desk_drawdown > 0 OR benchmark_drawdown > 0").count() == 0


def test_daily_returns_and_values(spark, demo):
    daily = spark.table(demo.table("daily_performance")).orderBy("session_day").collect()
    gold = spark.table(demo.table("portfolio_gold")).collect()
    by_day = {}
    for r in gold:
        by_day[r["session_day"]] = by_day.get(r["session_day"], 0.0) + r["portfolio_ret"]
    returns = [by_day[r["session_day"]] for r in daily]
    assert [r["portfolio_daily_return"] for r in daily] == pytest.approx(returns)
    assert [r["desk_value"] for r in daily] == pytest.approx(compound(returns, 1_000_000))


def test_summary_describes_the_daily_table(spark, demo):
    s = spark.table(demo.table("portfolio_summary")).first()
    daily = spark.table(demo.table("daily_performance")).orderBy("session_day").collect()
    assert (s["start_date"], s["end_date"]) == (daily[0]["session_day"], daily[-1]["session_day"])
    assert s["best_day"] == max(daily, key=lambda r: r["portfolio_daily_return"])["session_day"]
    assert s["worst_day"] == min(daily, key=lambda r: r["portfolio_daily_return"])["session_day"]
    assert s["max_desk_drawdown"] == min(r["desk_drawdown"] for r in daily)
    assert s["desk_return"] == pytest.approx(daily[-1]["desk_value"] / 1_000_000 - 1)
