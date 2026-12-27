"""Both scale-test designs must give the same answers as the demo and the reference."""

import pytest

from lehner_finance import pipeline, scale
from lehner_finance.config import Settings
from lehner_finance.quality import DataQualityError

PORTFOLIOS = 12
GOLD = ("daily_performance", "daily_sector_attribution", "sector_attribution", "portfolio_summary")


@pytest.fixture(scope="module")
def built(spark):
    base = Settings("spark_catalog", "lf_test_scale", key=scale.KEY)
    spark.sql(f"DROP SCHEMA IF EXISTS {base.namespace} CASCADE")
    pipeline.create_schema(spark, base)
    scale.build_feed(spark, base, PORTFOLIOS)
    designs = {}
    for name, build in (("original", scale.build_original), ("improved", scale.build_improved)):
        design = Settings("spark_catalog", "lf_test_scale", key=scale.KEY, prefix=f"{name}_")
        spark.sql(
            f"CREATE VIEW {design.table('portfolio_bronze')} AS "
            f"SELECT * FROM {base.table('portfolio_bronze')}"
        )
        build(spark, design, scale.Stopwatch())
        designs[name] = design
    return designs


def test_designs_agree_with_each_other_and_the_demo(spark, built, demo):
    original, improved = built["original"], built["improved"]
    counts = spark.table(improved.table("data_quality_summary")).first()
    assert (counts["raw_rows"], counts["accepted_rows"]) == (
        PORTFOLIOS * 1500 + 2,
        PORTFOLIOS * 1500,
    )
    assert (counts["duplicate_rows"], counts["null_return_rows"]) == (1, 1)
    for design in (original, improved):
        scale.check_in_sql(spark, design)
        assert scale.check_in_python(spark, design) < 0.01
        first = spark.table(design.table("portfolio_summary")).where("portfolio_id = 0").first()
        expected = spark.table(demo.table("portfolio_summary")).first()
        assert first["performance_gap_dollars"] == pytest.approx(
            expected["performance_gap_dollars"], abs=0.01
        )
    gaps = spark.table(original.table("portfolio_summary")).select("performance_gap_dollars")
    assert gaps.distinct().count() == PORTFOLIOS


def test_checks_catch_damage(spark, built):
    table = built["original"].table("sector_attribution")
    where = "WHERE portfolio_id = 3 AND sector = 'Banks'"
    spark.sql(f"UPDATE {table} SET active_pnl = active_pnl + 1 {where}")
    try:
        with pytest.raises(DataQualityError, match="1 portfolios don't reconcile, first 3"):
            scale.check_in_sql(spark, built["original"])
        with pytest.raises(DataQualityError, match="differs"):
            scale.check_in_python(spark, built["original"], [3])
    finally:
        spark.sql(f"UPDATE {table} SET active_pnl = active_pnl - 1 {where}")


def test_partial_refresh_equals_a_full_rebuild(spark, built):
    design = built["improved"]
    before = {t: spark.table(design.table(t)).collect() for t in GOLD}
    scale.correct_weights(spark, design, [2, 5], scale.Stopwatch())
    scale.check_in_sql(spark, design)
    assert scale.check_in_python(spark, design) < 0.01
    key = lambda row: str(row[:3])  # noqa: E731
    for table in GOLD:
        partial = sorted(spark.table(design.table(table)).collect(), key=key)
        untouched = [r for r in partial if r["portfolio_id"] not in (2, 5)]
        assert untouched == sorted(
            (r for r in before[table] if r["portfolio_id"] not in (2, 5)), key=key
        )
        assert partial != sorted(before[table], key=key)
        full = sorted(spark.sql(pipeline.gold_queries(design)[table]).collect(), key=key)
        assert len(full) == len(partial)
        for a, b in zip(full, partial, strict=True):
            for x, y in zip(a, b, strict=True):
                same = pytest.approx(y, rel=1e-9, abs=1e-6) if isinstance(y, float) else y
                assert x == same
