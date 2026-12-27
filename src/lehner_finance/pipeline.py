"""Bronze -> Silver -> Gold on Spark. The only module that builds tables."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from .attribution import attribute
from .config import OPENING_CAPITAL, RECONCILIATION_TOLERANCE_USD, Settings
from .metrics import drawdowns
from .quality import (
    ACCEPTED,
    BUILD_CHECKS,
    BUSINESS_COLUMNS,
    ROW_RULES,
    DataQualityError,
    silver_checks,
    status_expression,
)
from .simulation import bronze_observations

BRONZE_SCHEMA = (
    "session_day DATE, sector STRING, ret DOUBLE, desk_w DOUBLE, bench_w DOUBLE, "
    "ingestion_ts TIMESTAMP, source STRING, batch_id STRING"
)
CHECKS_SCHEMA = (
    "layer STRING, check_name STRING, passed BOOLEAN, failures BIGINT, "
    "detail STRING, checked_at TIMESTAMP"
)

TABLE_COMMENTS = {
    "portfolio_bronze": "Raw observations as received, defects included",
    "portfolio_silver": "Validated observations, one row per trading day and sector",
    "portfolio_quarantine": "Bronze rows rejected by Silver, with the reason",
    "data_quality_summary": "Row counts by quality outcome for the latest build",
    "data_quality_checks": "Pass/fail result of every critical check in the latest build",
    "portfolio_gold": "Weighted and active returns per trading day and sector",
    "daily_performance": "Desk and benchmark value, return and drawdown per trading day",
    "daily_sector_attribution": "Dollar P&L per trading day and sector; sums to the gap",
    "sector_attribution": "Full-period contribution per sector; sums to the gap",
    "portfolio_summary": "One-row headline results for the full period",
}


def _write(df, settings: Settings, table: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(settings.table(table))
    )
    comment = f"{settings.data_label}. {TABLE_COMMENTS[table]}."
    df.sparkSession.sql(f"COMMENT ON TABLE {settings.table(table)} IS '{comment}'")


def create_schema(spark, settings: Settings) -> None:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {settings.namespace} "
        f"COMMENT 'Lehner Finance Intelligence Platform demo. {settings.data_label}.'"
    )


# --------------------------------------------------------------------- Bronze


def build_bronze(spark, settings: Settings, rows: list[dict] | None = None) -> None:
    """Write raw observations untouched. `rows` lets tests inject bad data."""
    if rows is None:
        rows = bronze_observations(datetime.now(timezone.utc))
    columns = [column.split()[0] for column in BRONZE_SCHEMA.split(", ")]
    data = [tuple(row[column] for column in columns) for row in rows]
    _write(spark.createDataFrame(data, BRONZE_SCHEMA), settings, "portfolio_bronze")


# --------------------------------------------------------------------- Silver


def build_silver(spark, settings: Settings) -> None:
    """Split Bronze into accepted and quarantined rows, then run critical checks."""
    classified = spark.sql(
        f"""
        SELECT * EXCEPT (_occurrence), {status_expression()} AS quality_status
        FROM (
          SELECT *, row_number() OVER (
            PARTITION BY {_columns(settings)}{", ".join(BUSINESS_COLUMNS)} ORDER BY ingestion_ts
          ) AS _occurrence
          FROM {settings.table("portfolio_bronze")}
        )
        """
    )
    accepted = classified.where(f"quality_status = '{ACCEPTED}'").drop("quality_status")
    rejected = classified.where(f"quality_status <> '{ACCEPTED}'").withColumnRenamed(
        "quality_status", "reject_reason"
    )
    _write(accepted, settings, "portfolio_silver")
    _write(rejected, settings, "portfolio_quarantine")

    reason_counts = ", ".join(
        f"count_if(quality_status = '{name}') AS {name}_rows" for name, _ in ROW_RULES
    )
    classified.createOrReplaceTempView("_lf_classified")
    _write(
        spark.sql(
            f"""
            SELECT count(*) AS raw_rows, {reason_counts},
                   count_if(quality_status = '{ACCEPTED}') AS accepted_rows,
                   count_if(quality_status <> '{ACCEPTED}') AS rejected_rows,
                   current_timestamp() AS refreshed_at
            FROM _lf_classified
            """
        ),
        settings,
        "data_quality_summary",
    )

    results = _run_checks(
        spark, silver_checks(settings.key), silver=settings.table("portfolio_silver")
    )
    _record_checks(spark, settings, "silver", results)


# ----------------------------------------------------------------------- Gold


def _columns(settings: Settings) -> str:
    """The portfolio key as a column prefix, or nothing when there is one portfolio."""
    return f"{settings.key}, " if settings.key else ""


def gold_queries(settings: Settings) -> dict[str, str]:
    """The SQL behind each Gold table, in build order. The incremental pipeline uses it too."""
    t, key = settings.table, _columns(settings)
    group = f"GROUP BY {settings.key}" if key else ""
    join = f"JOIN sectors USING ({settings.key})" if key else "CROSS JOIN sectors"
    capital = f"CAST({OPENING_CAPITAL} AS DOUBLE)"
    # Contributions are fractions of opening capital, so they sum to the compounded
    # period returns; the *_pnl columns are the same thing in dollars.
    return {
        "portfolio_gold": f"""
            SELECT {key}session_day, sector, ret, desk_w, bench_w,
                   desk_w - bench_w AS active_weight,
                   ret * desk_w AS portfolio_ret,
                   ret * bench_w AS benchmark_ret,
                   ret * (desk_w - bench_w) AS active_ret,
                   source, batch_id
            FROM {t("portfolio_silver")}
            """,
        "daily_performance": _daily_performance(settings, capital),
        "daily_sector_attribution": f"""
            SELECT {key}session_day, g.sector, g.active_weight,
                   d.desk_open_value * g.portfolio_ret AS desk_pnl,
                   d.benchmark_open_value * g.benchmark_ret AS benchmark_pnl,
                   d.desk_open_value * g.portfolio_ret
                     - d.benchmark_open_value * g.benchmark_ret AS active_pnl
            FROM {t("portfolio_gold")} g
            JOIN {t("daily_performance")} d USING ({key}session_day)
            """,
        "sector_attribution": f"""
            SELECT {key}sector,
                   sum(desk_pnl) / {capital} AS portfolio_contribution,
                   sum(benchmark_pnl) / {capital} AS benchmark_contribution,
                   sum(active_pnl) / {capital} AS active_contribution,
                   avg(active_weight) AS active_weight,
                   sum(desk_pnl) AS desk_pnl,
                   sum(benchmark_pnl) AS benchmark_pnl,
                   sum(active_pnl) AS active_pnl
            FROM {t("daily_sector_attribution")}
            GROUP BY {key}sector
            """,
        "portfolio_summary": f"""
            WITH perf AS (
              SELECT {key}min(session_day) AS start_date, max(session_day) AS end_date,
                     max_by(desk_value, session_day) AS desk_end,
                     max_by(benchmark_value, session_day) AS bench_end,
                     min(desk_drawdown) AS max_desk_drawdown,
                     max_by(session_day, portfolio_daily_return) AS best_day,
                     min_by(session_day, portfolio_daily_return) AS worst_day
              FROM {t("daily_performance")} {group}
            ), sectors AS (
              SELECT {key}max_by(sector, active_pnl) FILTER (WHERE active_pnl > 0) AS best_sector,
                     min_by(sector, active_pnl) FILTER (WHERE active_pnl < 0) AS worst_sector
              FROM {t("sector_attribution")} {group}
            )
            SELECT {key}start_date, end_date, {capital} AS opening_capital,
                   desk_end AS ending_desk_value, bench_end AS ending_benchmark_value,
                   desk_end / {capital} - 1 AS desk_return,
                   bench_end / {capital} - 1 AS benchmark_return,
                   desk_end - bench_end AS performance_gap_dollars,
                   (desk_end - bench_end) / {capital} AS performance_gap_percent,
                   max_desk_drawdown, best_day, worst_day,
                   best_sector AS largest_positive_contributor,
                   worst_sector AS largest_negative_contributor
            FROM perf {join}
            """,
    }


def build_gold(spark, settings: Settings, sql_dir: Path | str) -> None:
    """Build every Gold table and view, then verify the published numbers."""
    for table, query in gold_queries(settings).items():
        _write(spark.sql(query), settings, table)

    run_sql_file(spark, settings, Path(sql_dir) / "create_views.sql")
    _record_checks(spark, settings, "gold", _gold_checks(spark, settings))


def _growth(column: str) -> str:
    """Running product of (1 + return). Spark SQL has no product(), so sum the logs.

    ln(0) is NULL and would be skipped, so a -100% day is handled explicitly.
    """
    return (
        f"CASE WHEN min({column}) OVER to_date <= -1 THEN 0D "
        f"ELSE exp(sum(ln(1 + {column})) OVER to_date) END"
    )


def _daily_performance(settings: Settings, capital: str) -> str:
    key = _columns(settings)
    each = f"PARTITION BY {settings.key} " if key else ""
    return f"""
        WITH daily AS (
          SELECT {key}session_day,
                 sum(portfolio_ret) AS portfolio_daily_return,
                 sum(benchmark_ret) AS benchmark_daily_return,
                 sum(active_ret) AS active_daily_return
          FROM {settings.table("portfolio_gold")}
          GROUP BY {key}session_day
        ), valued AS (
          SELECT *,
                 {capital} * {_growth("portfolio_daily_return")} AS desk_value,
                 {capital} * {_growth("benchmark_daily_return")} AS benchmark_value
          FROM daily
          WINDOW to_date AS ({each}ORDER BY session_day ROWS UNBOUNDED PRECEDING)
        )
        SELECT {key}session_day,
               portfolio_daily_return, benchmark_daily_return, active_daily_return,
               lag(desk_value, 1, {capital}) OVER ({each}ORDER BY session_day) AS desk_open_value,
               lag(benchmark_value, 1, {capital}) OVER ({each}ORDER BY session_day)
                 AS benchmark_open_value,
               desk_value, benchmark_value,
               desk_value - benchmark_value AS performance_gap,
               desk_value / greatest({capital}, max(desk_value) OVER to_date) - 1
                 AS desk_drawdown,
               benchmark_value / greatest({capital}, max(benchmark_value) OVER to_date) - 1
                 AS benchmark_drawdown
        FROM valued
        WINDOW to_date AS ({each}ORDER BY session_day ROWS UNBOUNDED PRECEDING)
        """


# --------------------------------------------------------------------- Checks


def _gold_checks(spark, settings: Settings) -> list[tuple[str, int, str]]:
    """Recompute results from Silver in plain Python and compare with Gold."""
    silver = [row.asDict() for row in spark.table(settings.table("portfolio_silver")).collect()]
    daily = spark.table(settings.table("daily_performance")).orderBy("session_day").collect()
    sectors = spark.table(settings.table("sector_attribution")).collect()
    summary = spark.table(settings.table("portfolio_summary")).first()
    reference = attribute(silver, OPENING_CAPITAL)

    gap = summary["performance_gap_dollars"]
    attributed = sum(row["active_pnl"] for row in sectors)
    reference_sectors = reference.by_sector()

    def worst(pairs) -> float:
        return max(abs(a - b) for a, b in pairs)

    differences = {
        "attribution_reconciles_to_gap": abs(attributed - gap),
        "gap_matches_reference": abs(gap - reference.gap),
        "desk_values_match_reference": worst(
            zip((row["desk_value"] for row in daily), reference.desk_values, strict=True)
        ),
        "benchmark_values_match_reference": worst(
            zip((row["benchmark_value"] for row in daily), reference.benchmark_values, strict=True)
        ),
        "sector_pnl_matches_reference": worst(
            (row["active_pnl"], reference_sectors[row["sector"]]) for row in sectors
        ),
    }
    results = [
        (name, int(not diff < RECONCILIATION_TOLERANCE_USD), f"max difference ${diff:.6f}")
        for name, diff in differences.items()
    ]
    expected_drawdown = min(drawdowns(reference.desk_values, OPENING_CAPITAL))
    diff = abs(summary["max_desk_drawdown"] - expected_drawdown)
    results.append(("max_drawdown_matches_reference", int(not diff < 1e-9), f"{diff:.2e}"))
    return results


def verify_build(spark, settings: Settings) -> None:
    """Final gate: check the finished build as a whole before anything uses it."""
    names = (
        "data_quality_checks",
        "portfolio_silver",
        "daily_performance",
        "monthly_performance",
        "monthly_sector_attribution",
    )
    results = _run_checks(spark, BUILD_CHECKS, **{name: settings.table(name) for name in names})
    _record_checks(spark, settings, "build", results)


def _run_checks(spark, checks, **tables: str) -> list[tuple[str, int, str]]:
    """Run queries that return offenders: (check name, offender count, first few details)."""
    results = []
    for name, query in checks:
        details = [row["detail"] for row in spark.sql(query.format(**tables)).collect()]
        results.append((name, len(details), "; ".join(details[:5])))
    return results


def _record_checks(spark, settings: Settings, layer: str, results) -> None:
    """Store check results first, then fail, so a failed run leaves evidence."""
    now = datetime.now(timezone.utc)
    table = settings.table("data_quality_checks")
    rows = [(layer, name, n == 0, n, detail, now) for name, n, detail in results]
    df = spark.createDataFrame(rows, CHECKS_SCHEMA)
    if layer == "silver":  # a new build starts a new report
        _write(df, settings, "data_quality_checks")
    else:
        spark.sql(f"DELETE FROM {table} WHERE layer = '{layer}'")
        df.write.format("delta").mode("append").saveAsTable(table)
    failed = [f"{name} ({detail})" for name, n, detail in results if n]
    if failed:
        raise DataQualityError(f"{layer} checks failed: " + "; ".join(failed))


# ------------------------------------------------------------------ SQL files


def sql_statements(text: str) -> list[str]:
    """Split a SQL file on semicolons, ignoring full-line comments."""
    code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    return [statement.strip() for statement in code.split(";") if statement.strip()]


def run_sql_file(spark, settings: Settings, path: Path | str) -> list:
    """Run a SQL file against the demo schema and return one DataFrame per statement."""
    spark.sql(f"USE {settings.namespace}")
    text = Path(path).read_text(encoding="utf-8").replace("SIMULATED DATA", settings.data_label)
    return [spark.sql(s) for s in sql_statements(text)]
