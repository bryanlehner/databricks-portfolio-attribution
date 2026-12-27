"""The job's final gate must pass a good build and stop a damaged one."""

from pathlib import Path

import pytest
import yaml

from lehner_finance import pipeline
from lehner_finance.quality import BUILD_CHECKS, DataQualityError

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def built(spark, scratch, raw_rows):
    pipeline.build_bronze(spark, scratch, raw_rows)
    pipeline.build_silver(spark, scratch)
    pipeline.build_gold(spark, scratch, ROOT / "sql")
    return scratch


def test_gate_passes_then_catches_each_kind_of_damage(spark, built):
    checks = built.table("data_quality_checks")
    for _ in range(2):  # running it again must not add rows
        pipeline.verify_build(spark, built)
        assert spark.table(checks).where("layer = 'build' AND passed").count() == len(BUILD_CHECKS)

    pnl = built.table("daily_sector_attribution")
    spark.sql(f"UPDATE {pnl} SET active_pnl = active_pnl + 1 WHERE session_day = '2025-03-03'")
    with pytest.raises(DataQualityError, match="monthly_attribution_reconciles.*2025-03-01"):
        pipeline.verify_build(spark, built)

    spark.sql(f"DELETE FROM {built.table('daily_performance')} WHERE session_day = '2025-06-02'")
    with pytest.raises(DataQualityError, match="every_silver_day_is_in_gold.*2025-06-02"):
        pipeline.verify_build(spark, built)

    spark.sql(f"UPDATE {checks} SET passed = false WHERE check_name = 'silver_not_empty'")
    with pytest.raises(DataQualityError, match="no_earlier_check_failed.*silver_not_empty"):
        pipeline.verify_build(spark, built)

    spark.sql(f"DELETE FROM {checks} WHERE layer = 'gold'")
    with pytest.raises(DataQualityError, match="every_layer_was_checked.*gold"):
        pipeline.verify_build(spark, built)


def test_job_runs_every_step_in_order_without_retries():
    text = (ROOT / "resources" / "jobs.yml").read_text(encoding="utf-8")
    job = yaml.safe_load(text)["resources"]["jobs"]["portfolio_refresh"]
    previous = []
    for task in job["tasks"]:
        assert task.get("depends_on", []) == previous
        assert task["max_retries"] == 0 and task["disable_auto_optimization"]
        assert (ROOT / "resources" / task["notebook_task"]["notebook_path"]).is_file()
        previous = [{"task_key": task["task_key"]}]


def test_bundle_never_uploads_private_files():
    sync = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))["sync"]
    assert sync["paths"] == ["notebooks", "sql", "src"]
    assert "notebooks/06_*" in sync["exclude"]
