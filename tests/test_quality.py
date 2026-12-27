import pytest

from lehner_finance import pipeline
from lehner_finance.quality import DataQualityError


def reasons(spark, settings):
    rows = spark.table(settings.table("portfolio_quarantine")).collect()
    return sorted(row["reject_reason"] for row in rows)


def build(spark, settings, rows):
    pipeline.build_bronze(spark, settings, rows)
    pipeline.build_silver(spark, settings)


def test_bronze_keeps_the_defects(spark, demo):
    bronze = spark.table(demo.table("portfolio_bronze"))
    assert bronze.count() == 1502
    assert bronze.where("ret IS NULL").count() == 1


def test_silver_removes_only_the_planted_defects(spark, demo):
    silver = spark.table(demo.table("portfolio_silver"))
    assert silver.count() == 1500
    assert silver.where("ret IS NULL OR ret < -1").count() == 0
    assert silver.select("session_day", "sector").distinct().count() == 1500
    assert reasons(spark, demo) == ["duplicate", "null_return"]


def test_quality_summary_accounts_for_every_row(spark, demo):
    s = spark.table(demo.table("data_quality_summary")).first()
    assert (s["raw_rows"], s["accepted_rows"], s["rejected_rows"]) == (1502, 1500, 2)
    assert (s["duplicate_rows"], s["null_return_rows"], s["invalid_weight_rows"]) == (1, 1, 0)


def test_each_kind_of_bad_row_is_quarantined_with_its_reason(spark, scratch, raw_rows):
    base = raw_rows[0]
    bad = {
        "null_key": [{"sector": None}, {"session_day": None}],
        "null_return": [{"ret": None}, {"ret": float("nan")}],
        "invalid_return": [{"ret": -1.01}, {"ret": float("inf")}],
        "invalid_weight": [
            {"desk_w": -0.1}, {"desk_w": 1.1}, {"bench_w": None}, {"bench_w": float("nan")},
        ],
    }  # fmt: skip
    injected = [{**base, **change} for changes in bad.values() for change in changes]
    build(spark, scratch, raw_rows + injected)

    planted = ["duplicate", "null_return"]
    expected = sorted(planted + [name for name, changes in bad.items() for _ in changes])
    assert reasons(spark, scratch) == expected
    assert spark.table(scratch.table("portfolio_silver")).count() == 1500


def test_missing_sector_fails_and_is_reported(spark, scratch, raw_rows):
    """Losing a real row leaves a day whose weights no longer sum to one."""
    raw_rows[0]["ret"] = None
    with pytest.raises(DataQualityError, match="daily_weights_sum_to_one.*2025-01-02"):
        build(spark, scratch, raw_rows)
    failed = spark.table(scratch.table("data_quality_checks")).where("NOT passed").collect()
    assert [row["check_name"] for row in failed] == ["daily_weights_sum_to_one"]


def test_conflicting_returns_for_one_key_fail(spark, scratch, raw_rows):
    raw_rows.append({**raw_rows[0], "ret": raw_rows[0]["ret"] + 0.01})
    with pytest.raises(DataQualityError, match="one_row_per_day_and_sector"):
        build(spark, scratch, raw_rows)


def test_empty_feed_fails(spark, scratch):
    with pytest.raises(DataQualityError, match="silver_not_empty"):
        build(spark, scratch, [])
