"""Scale test: the same calculations for thousands of simulated portfolios, built two ways.

    original   what pipeline.py does today, with a portfolio key added
    improved   each row classified and stored once, tables clustered by portfolio, corrections
               applied to the affected portfolios only, and Python checking a sample

Portfolio 0 is the demo's own desk, so its gap is known. Used only by the scale test.
"""

from __future__ import annotations

import time
from collections import defaultdict
from contextlib import contextmanager
from datetime import date

from .attribution import attribute
from .config import OPENING_CAPITAL, RECONCILIATION_TOLERANCE_USD, Settings
from .pipeline import _run_checks, _write, build_silver, gold_queries
from .quality import (
    ACCEPTED,
    BUSINESS_COLUMNS,
    ROW_RULES,
    DataQualityError,
    silver_checks,
    status_expression,
)
from .simulation import SECTORS, clean_observations

KEY = "portfolio_id"
ROWS_PER_PORTFOLIO = 1_500
SAMPLE = 100
CORRECTED_DAY = date(2025, 6, 2)
# One portfolio in a thousand gets a repeated row and a row with no return.
DEFECT = f"{KEY} % 1000 = 7 AND session_day = DATE'2025-03-03' AND sector = 'Energy'"


class Stopwatch:
    """Collects (step, seconds)."""

    def __init__(self) -> None:
        self.steps: list[tuple[str, float]] = []

    @contextmanager
    def time(self, step: str):
        start = time.perf_counter()
        yield
        self.steps.append((step, time.perf_counter() - start))


# ----------------------------------------------------------------------- Data


def build_feed(spark, settings: Settings, portfolios: int) -> None:
    """Every portfolio sees the same market and has its own weights, which add up to one."""
    returns = [(r["session_day"], r["sector"], r["ret"]) for r in clean_observations()]
    spark.createDataFrame(
        returns, "session_day DATE, sector STRING, ret DOUBLE"
    ).createOrReplaceTempView("_lf_returns")
    weights = [(s.name, s.desk_w, s.bench_w) for s in SECTORS]
    spark.createDataFrame(
        weights, "sector STRING, desk_w DOUBLE, bench_w DOUBLE"
    ).createOrReplaceTempView("_lf_weights")
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {settings.table("portfolio_bronze")} USING DELTA
        COMMENT '{settings.data_label}. Scale test feed.' AS
        WITH tilted AS (
          SELECT CAST(id AS INT) AS {KEY}, sector, bench_w,
                 desk_w * IF(id = 0, 1D, 0.5 + pmod(xxhash64(id, sector), 1000000) / 1e6) AS w
          FROM range({int(portfolios)}) CROSS JOIN _lf_weights
        ), books AS (
          SELECT {KEY}, sector, bench_w, w / sum(w) OVER (PARTITION BY {KEY}) AS desk_w
          FROM tilted
        ), clean AS (
          SELECT {KEY}, session_day, sector, ret, desk_w, bench_w
          FROM books JOIN _lf_returns USING (sector)
        )
        -- Copies come from one row, not a second calculation: summing decimals in another order can
        -- change the last digit, and then a repeat would no longer be exact.
        SELECT {KEY}, session_day, sector, IF(copy = 3, NULL, ret) AS ret, desk_w, bench_w,
               TIMESTAMP'2026-01-02' AS ingestion_ts, 'SIMULATED' AS source, 'scale' AS batch_id
        FROM clean LATERAL VIEW explode(IF({DEFECT}, array(1, 2, 3), array(1))) AS copy
        """
    )


# ------------------------------------------------------------- Original design


def build_original(spark, settings: Settings, clock: Stopwatch) -> None:
    with clock.time("silver"):
        build_silver(spark, settings)
    with clock.time("gold"):
        for table, query in gold_queries(settings).items():
            _write(spark.sql(query), settings, table)


# ------------------------------------------------------------- Improved design


def _create(spark, settings: Settings, table: str, query: str) -> None:
    spark.sql(
        f"CREATE OR REPLACE TABLE {settings.table(table)} USING DELTA CLUSTER BY ({KEY}) "
        f"COMMENT '{settings.data_label}. Scale test.' AS {query}"
    )


def _view(spark, settings: Settings, name: str, query: str) -> None:
    spark.sql(
        f"CREATE OR REPLACE VIEW {settings.table(name)} "
        f"COMMENT '{settings.data_label}. Scale test.' AS {query}"
    )


def build_improved(spark, settings: Settings, clock: Stopwatch) -> None:
    checked = settings.table("portfolio_checked")
    with clock.time("silver"):
        # One table holds every row with its result; Silver and quarantine are views of it.
        _create(
            spark,
            settings,
            "portfolio_checked",
            f"""
            SELECT * EXCEPT (_occurrence), {status_expression()} AS quality_status
            FROM (
              SELECT *, row_number() OVER (
                PARTITION BY {KEY}, {", ".join(BUSINESS_COLUMNS)} ORDER BY ingestion_ts
              ) AS _occurrence
              FROM {settings.table("portfolio_bronze")}
            )
            """,
        )
        _view(
            spark,
            settings,
            "portfolio_silver",
            f"SELECT * EXCEPT (quality_status) FROM {checked} WHERE quality_status = '{ACCEPTED}'",
        )
        _view(
            spark,
            settings,
            "portfolio_quarantine",
            f"SELECT * EXCEPT (quality_status), quality_status AS reject_reason "
            f"FROM {checked} WHERE quality_status <> '{ACCEPTED}'",
        )
        reasons = ", ".join(f"count_if(quality_status = '{n}') AS {n}_rows" for n, _ in ROW_RULES)
        spark.sql(
            f"CREATE OR REPLACE TABLE {settings.table('data_quality_summary')} USING DELTA "
            f"COMMENT '{settings.data_label}. Scale test.' AS SELECT count(*) AS raw_rows, "
            f"{reasons}, count_if(quality_status = '{ACCEPTED}') AS accepted_rows FROM {checked}"
        )
        silver = settings.table("portfolio_silver")
        _raise_on(_run_checks(spark, silver_checks(KEY), silver=silver))
    with clock.time("gold"):
        for table, query in gold_queries(settings).items():
            # portfolio_gold only multiplies columns, so it isn't stored.
            make = _view if table == "portfolio_gold" else _create
            make(spark, settings, table, query)


def correct_weights(spark, settings: Settings, portfolios: list[int], clock: Stopwatch) -> None:
    """Fix one day's weights for some portfolios, then rebuild only those portfolios."""
    chosen = f"{KEY} IN ({', '.join(str(int(p)) for p in portfolios)})"
    with clock.time("correction"):
        spark.sql(
            f"""
            UPDATE {settings.table("portfolio_checked")}
            SET desk_w = desk_w + CASE sector WHEN 'Banks' THEN 0.01 ELSE -0.01 END
            WHERE {chosen} AND session_day = DATE'{CORRECTED_DAY}'
              AND sector IN ('Banks', 'Semiconductors')
            """
        )
        for table, query in gold_queries(settings).items():
            if table != "portfolio_gold":
                (
                    spark.sql(f"SELECT * FROM ({query}) WHERE {chosen}")
                    .write.format("delta")
                    .mode("overwrite")
                    .option("replaceWhere", chosen)
                    .saveAsTable(settings.table(table))
                )


# --------------------------------------------------------------------- Checks


def _raise_on(results) -> None:
    failed = [f"{name} ({detail})" for name, n, detail in results if n]
    if failed:
        raise DataQualityError("scale checks failed: " + "; ".join(failed))


def check_in_python(spark, settings: Settings, portfolios: list[int] | None = None) -> float:
    """Largest dollar difference from the plain-Python reference. None checks every portfolio."""
    chosen = "true"
    if portfolios is not None:
        chosen = f"{KEY} IN ({', '.join(str(int(p)) for p in portfolios)})"
    rows, values, sectors = defaultdict(list), defaultdict(list), defaultdict(dict)
    for row in spark.table(settings.table("portfolio_silver")).where(chosen).collect():
        rows[row[KEY]].append(row.asDict())
    daily = spark.table(settings.table("daily_performance")).where(chosen)
    for row in daily.select(KEY, "session_day", "desk_value", "benchmark_value").collect():
        values[row[KEY]].append((row["session_day"], row["desk_value"], row["benchmark_value"]))
    for row in spark.table(settings.table("sector_attribution")).where(chosen).collect():
        sectors[row[KEY]][row["sector"]] = row["active_pnl"]
    if not rows or not rows.keys() == values.keys() == sectors.keys():
        raise DataQualityError("Silver and Gold hold different portfolios")
    if portfolios is not None and rows.keys() != set(portfolios):
        raise DataQualityError("Some sampled portfolios are missing")

    worst = 0.0
    for portfolio, observations in rows.items():
        want = attribute(observations, OPENING_CAPITAL)
        got = sorted(values[portfolio])
        if [day for day, _, _ in got] != want.days:
            raise DataQualityError(f"Portfolio {portfolio} has the wrong days")
        by_sector = want.by_sector()
        if by_sector.keys() != sectors[portfolio].keys():
            raise DataQualityError(f"Portfolio {portfolio} has the wrong sectors")
        differences = [
            *(abs(g[1] - w) for g, w in zip(got, want.desk_values, strict=True)),
            *(abs(g[2] - w) for g, w in zip(got, want.benchmark_values, strict=True)),
            *(abs(sectors[portfolio][name] - pnl) for name, pnl in by_sector.items()),
        ]
        worst = max(worst, *differences)
    if not worst < RECONCILIATION_TOLERANCE_USD:
        raise DataQualityError(f"Gold differs from the reference by up to ${worst:.6f}")
    return worst


def check_in_sql(spark, settings: Settings) -> None:
    """For every portfolio: all Silver rows reached Gold, and attribution adds up to the gap."""
    t = settings.table
    query = f"""
        WITH silver AS (
          SELECT {KEY}, count(*) AS n FROM {t("portfolio_silver")} GROUP BY {KEY}
        ), gold AS (
          SELECT {KEY}, count(*) AS n, sum(active_pnl) AS pnl
          FROM {t("daily_sector_attribution")} GROUP BY {KEY}
        ), sectors AS (
          SELECT {KEY}, sum(active_pnl) AS pnl FROM {t("sector_attribution")} GROUP BY {KEY}
        ), joined AS (
          SELECT {KEY}, silver.n AS silver_rows, gold.n AS gold_rows, gold.pnl AS daily_pnl,
                 sectors.pnl AS sector_pnl, p.performance_gap_dollars AS gap
          FROM silver FULL OUTER JOIN gold USING ({KEY}) FULL OUTER JOIN sectors USING ({KEY})
          FULL OUTER JOIN {t("portfolio_summary")} p USING ({KEY})
        ), wrong AS (
          SELECT {KEY} FROM joined
          WHERE NOT coalesce(silver_rows = gold_rows
            AND abs(daily_pnl - gap) < {RECONCILIATION_TOLERANCE_USD}
            AND abs(sector_pnl - gap) < {RECONCILIATION_TOLERANCE_USD}, false)
        )
        SELECT count(*) AS n, min({KEY}) AS first FROM wrong
        """
    row = spark.sql(query).first()
    if row["n"]:
        raise DataQualityError(f"{row['n']} portfolios don't reconcile, first {row['first']}")


def sample(portfolios: int, size: int = SAMPLE) -> list[int]:
    """Evenly spaced portfolios. Always includes portfolio 0, the demo's own desk."""
    size = min(size, portfolios)
    return [i * portfolios // size for i in range(size)]


def lookup(spark, settings: Settings, portfolio: int) -> list:
    """What a dashboard asks for: one portfolio's monthly attribution by sector."""
    return spark.sql(
        f"""
        SELECT date_trunc('month', session_day) AS month, sector, sum(active_pnl) AS active_pnl
        FROM {settings.table("daily_sector_attribution")}
        WHERE {KEY} = {int(portfolio)} GROUP BY ALL
        """
    ).collect()
