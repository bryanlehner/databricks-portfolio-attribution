from pathlib import Path

import pytest

from lehner_finance import pipeline
from lehner_finance.quality import DataQualityError

ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "sql"


def test_sector_impact_sums_to_final_gap(spark, demo):
    sectors = spark.table(demo.table("sector_attribution")).collect()
    last = spark.table(demo.table("daily_performance")).orderBy("session_day").collect()[-1]
    total_sector_impact = sum(r["active_pnl"] for r in sectors)
    assert abs(total_sector_impact - (last["desk_value"] - last["benchmark_value"])) < 0.01


def test_contributions_sum_to_compounded_returns(spark, demo):
    sectors = spark.table(demo.table("sector_attribution")).collect()
    s = spark.table(demo.table("portfolio_summary")).first()
    assert sum(r["portfolio_contribution"] for r in sectors) == pytest.approx(s["desk_return"])
    assert sum(r["benchmark_contribution"] for r in sectors) == pytest.approx(s["benchmark_return"])


def test_every_month_reconciles(spark, demo):
    months = spark.table(demo.table("monthly_performance")).collect()
    by_sector = spark.table(demo.table("monthly_sector_attribution")).collect()
    assert len(months) == 12
    for m in months:
        impact = sum(r["active_pnl"] for r in by_sector if r["month"] == m["month"])
        assert abs(impact - m["gap_change"]) < 0.01


def test_demo_story(spark, demo):
    """The desk leads until December, then semiconductors put it behind."""
    s = spark.table(demo.table("portfolio_summary")).first()
    months = spark.table(demo.table("monthly_performance")).orderBy("month").collect()
    assert months[-2]["closing_gap"] > 0 > months[-1]["closing_gap"]
    assert s["largest_negative_contributor"] == "Semiconductors"


def test_gold_gate_catches_wrong_numbers(spark, scratch, raw_rows):
    pipeline.build_bronze(spark, scratch, raw_rows)
    pipeline.build_silver(spark, scratch)
    pipeline.build_gold(spark, scratch, SQL_DIR)
    spark.sql(
        f"UPDATE {scratch.table('sector_attribution')} SET active_pnl = active_pnl + 1 "
        "WHERE sector = 'Banks'"
    )
    with pytest.raises(DataQualityError, match="attribution_reconciles_to_gap"):
        pipeline._record_checks(spark, scratch, "gold", pipeline._gold_checks(spark, scratch))


def test_rebuild_gives_the_same_results(spark, scratch, raw_rows):
    results = []
    for _ in range(2):
        pipeline.build_bronze(spark, scratch, raw_rows)
        pipeline.build_silver(spark, scratch)
        pipeline.build_gold(spark, scratch, SQL_DIR)
        results.append(spark.table(scratch.table("portfolio_summary")).first())
    assert results[0]["performance_gap_dollars"] == pytest.approx(
        results[1]["performance_gap_dollars"], abs=1e-6
    )
    assert spark.table(scratch.table("data_quality_checks")).count() == 9


def test_total_loss_wipes_out_the_account(spark, scratch, raw_rows):
    """-100% is a valid return, and ln(1 + ret) must not silently skip it."""
    last_day = max(r["session_day"] for r in raw_rows)
    for row in raw_rows:
        if row["session_day"] == last_day:
            row["ret"] = -1.0
    pipeline.build_bronze(spark, scratch, raw_rows)
    pipeline.build_silver(spark, scratch)
    pipeline.build_gold(spark, scratch, SQL_DIR)
    s = spark.table(scratch.table("portfolio_summary")).first()
    assert (s["ending_desk_value"], s["max_desk_drawdown"]) == (0.0, -1.0)


@pytest.mark.parametrize(
    "name", ["portfolio_metrics.sql", "attribution.sql", "genie_sample_queries.sql"]
)
def test_sql_files_return_rows(spark, demo, name):
    frames = pipeline.run_sql_file(spark, demo, SQL_DIR / name)
    assert frames and all(frame.count() > 0 for frame in frames)


def test_demo_query_notebook_runs(spark, demo):
    text = (ROOT / "notebooks" / "05_demo_queries.sql").read_text(encoding="utf-8")
    # Local Spark with Delta cannot bind :namespace inside IDENTIFIER, so insert
    # the value as text. Databricks supplies it as a notebook parameter.
    text = text.replace(":namespace", f"'{demo.namespace}'")
    queries = pipeline.sql_statements(text)
    assert len(queries) == 5
    assert all(spark.sql(query).count() > 0 for query in queries)
