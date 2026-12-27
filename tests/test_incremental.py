"""The feed, the publishing rules, and the promise that both ways of loading agree."""

import pytest

from lehner_finance import incremental
from lehner_finance.attribution import attribute
from lehner_finance.config import OPENING_CAPITAL
from lehner_finance.pipeline import gold_queries
from lehner_finance.quality import ACCEPTED, FEED_RULES, status_expression
from lehner_finance.simulation import clean_observations, trading_days


def rows_up_to(stage):
    return [
        row | {"file_name": name}
        for number in range(1, stage + 1)
        for name, rows in incremental.landing_files(number).items()
        for row in rows
    ]


def load(spark, settings, rows):
    """Stand in for Auto Loader and AUTO CDC, which only run on Databricks."""
    t = settings.table
    schema = incremental.FEED_SCHEMA + ", file_name STRING"
    columns = [part.split()[0] for part in schema.split(", ")]
    spark.createDataFrame(
        [tuple(r[c] for c in columns) for r in rows], schema
    ).createOrReplaceTempView("feed")

    def save(name, query):
        spark.sql(f"CREATE OR REPLACE TABLE {t(name)} USING DELTA AS {query}")

    save(
        "portfolio_bronze",
        f"SELECT *, {status_expression(FEED_RULES)} AS quality_status FROM (SELECT *, "
        "CAST(NULL AS STRING) AS _rescued_data, current_timestamp() AS ingestion_ts FROM feed)",
    )
    save(
        "portfolio_quarantine",
        f"SELECT * FROM {t('portfolio_bronze')} WHERE quality_status <> '{ACCEPTED}'",
    )
    accepted = f"(SELECT * FROM {t('portfolio_bronze')} WHERE quality_status = '{ACCEPTED}')"
    save(
        "portfolio_history",
        "SELECT * EXCEPT (n), lead(revision) OVER (PARTITION BY session_day, sector "
        "ORDER BY revision) AS __END_AT FROM (SELECT *, row_number() OVER (PARTITION BY "
        f"session_day, sector, revision ORDER BY ret) AS n FROM {accepted}) WHERE n = 1",
    )
    spark.createDataFrame(
        [(d,) for d in trading_days()], "session_day DATE"
    ).createOrReplaceTempView("calendar_days")
    save("trading_calendar", "SELECT * FROM calendar_days")
    save("day_status", incremental.day_status_query(settings, accepted))
    save("portfolio_silver", incremental.silver_query(settings))


def unpublished(spark, settings):
    rows = spark.table(settings.table("day_status")).where("status <> 'published'")
    return [
        (str(r["session_day"]), r["status"], r["problem"])
        for r in rows.sort("session_day").collect()
    ]


def test_every_clean_row_arrives_by_the_last_stage():
    key = lambda r: (r["session_day"], r["sector"], r["ret"])  # noqa: E731
    assert sorted(map(key, incremental.expected_rows(3))) == sorted(map(key, clean_observations()))
    assert max(r["session_day"] for r in incremental.expected_rows(2)).isoformat() == "2025-12-08"


def test_missing_row_holds_that_day_and_every_later_day(spark, scratch):
    load(spark, scratch, rows_up_to(2))
    assert unpublished(spark, scratch) == [
        ("2025-12-09", "held", "incomplete: weights add up to desk 0.7, benchmark 0.8"),
        ("2025-12-10", "waiting", None),
        ("2025-12-11", "waiting", None),
        ("2025-12-12", "waiting", None),
    ]


def test_late_and_corrected_rows_end_at_the_full_rebuild(spark, scratch):
    load(spark, scratch, rows_up_to(3))
    for name, query in gold_queries(scratch).items():
        spark.sql(f"CREATE OR REPLACE TABLE {scratch.table(name)} USING DELTA AS {query}")
    assert "250 days published" in incremental.check_published(spark, scratch, 3)
    gap = spark.table(scratch.table("portfolio_summary")).first()["performance_gap_dollars"]
    assert gap == pytest.approx(attribute(clean_observations(), OPENING_CAPITAL).gap, abs=0.01)
    summary = spark.sql(incremental.load_summary_query(scratch)).first()
    assert (summary["raw_rows"], summary["rejected_rows"], summary["corrected_rows"]) == (
        1503,
        1,
        1,
    )


def test_doubtful_days_are_held_with_a_reason(spark, scratch):
    rows = [r for r in rows_up_to(1) if str(r["session_day"]) != "2025-11-26"]
    by_day = {str(r["session_day"]): r for r in rows}
    rows.append(by_day["2025-11-24"] | {"ret": 0.5})
    rows.append(by_day["2025-11-25"] | {"ret": None, "revision": 2})
    load(spark, scratch, rows)
    assert unpublished(spark, scratch) == [
        ("2025-11-24", "held", "two versions of the same row"),
        ("2025-11-25", "held", "a correction was rejected"),
        ("2025-11-26", "held", "no data received"),
        ("2025-11-28", "waiting", None),
    ]
