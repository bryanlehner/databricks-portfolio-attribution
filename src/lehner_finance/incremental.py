"""Incremental loading: the simulated daily feed, the rules for publishing a day, and a check.

The feed arrives in three stages, so the demo can show ordinary, late and corrected data:

    1  January to November, one file per day, including the two planted defects
    2  December 1 to 12, with one row missing and one wrong return
    3  the late row, the corrected return, and the rest of December

Returns compound, so a day is published only when it and every earlier day are complete.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timezone

from .attribution import attribute
from .config import OPENING_CAPITAL, RECONCILIATION_TOLERANCE_USD, WEIGHT_SUM_TOLERANCE, Settings
from .quality import ACCEPTED, DataQualityError
from .simulation import SECTORS, bronze_observations, clean_observations

STAGES = (1, 2, 3)
LATE = (date(2025, 12, 9), "Semiconductors")
CORRECTED = (date(2025, 12, 3), "Banks")

FEED_SCHEMA = (
    "session_day DATE, sector STRING, ret DOUBLE, desk_w DOUBLE, bench_w DOUBLE, "
    "revision INT, source STRING, batch_id STRING"
)


# ----------------------------------------------------------------------- Feed


def _stage_of(day: date) -> int:
    if day < date(2025, 12, 1):
        return 1
    return 2 if day <= date(2025, 12, 12) else 3


def landing_files(stage: int) -> dict[str, list[dict]]:
    """The files that arrive in one stage: `{file name: rows}`."""
    files: dict[str, list[dict]] = defaultdict(list)
    for raw in bronze_observations(datetime.now(timezone.utc)):
        row = {k: v for k, v in raw.items() if k != "ingestion_ts"} | {"revision": 1}
        key, day = (row["session_day"], row["sector"]), row["session_day"]
        if key == LATE:
            if stage == 3:
                files[f"{day}-late.json"].append(row)
            continue
        if key == CORRECTED:
            if stage == 3:
                files[f"{day}-revision-2.json"].append(row | {"revision": 2})
            row = row | {"ret": round(row["ret"] * 10, 8)}  # a misplaced decimal point
        if _stage_of(day) == stage:
            files[f"{day}.json"].append(row)
    return dict(files)


def expected_rows(stage: int) -> list[dict]:
    """What should be published after a stage, worked out without Spark."""
    latest: dict[tuple, dict] = {}
    for number in range(1, stage + 1):
        for rows in landing_files(number).values():
            for row in rows:
                key = (row["session_day"], row["sector"])
                if row["ret"] is not None and row["revision"] >= latest.get(key, row)["revision"]:
                    latest[key] = row
    published = []
    for day in sorted({row["session_day"] for row in clean_observations()}):
        rows = [row for (d, _), row in latest.items() if d == day]
        if len(rows) < len(SECTORS):
            break
        published += rows
    return published


# ------------------------------------------------------------------------ SQL


def current_rows(settings: Settings) -> str:
    """The latest revision of every row. AUTO CDC leaves its end marker empty."""
    return f"(SELECT * FROM {settings.table('portfolio_history')} WHERE __END_AT IS NULL)"


def day_status_query(settings: Settings, accepted: str) -> str:
    """One row per day: published, held (has a problem) or waiting (behind a held day)."""
    t = settings.table
    return f"""
        WITH latest AS {current_rows(settings)},
        totals AS (
          SELECT session_day, sum(desk_w) AS desk_weight, sum(bench_w) AS bench_weight
          FROM latest GROUP BY session_day
        ), conflicts AS (
          SELECT DISTINCT session_day FROM (
            SELECT a.session_day, a.sector
            FROM {accepted} a
            JOIN latest l ON a.session_day = l.session_day AND a.sector = l.sector
              AND a.revision = l.revision
            GROUP BY a.session_day, a.sector
            HAVING count(DISTINCT struct(a.ret, a.desk_w, a.bench_w)) > 1
          )
        ), bad_corrections AS (
          SELECT DISTINCT q.session_day
          FROM {t("portfolio_quarantine")} q
          JOIN latest l ON q.session_day = l.session_day AND q.sector = l.sector
          WHERE q.revision > l.revision
        ), days AS (
          SELECT coalesce(c.session_day, totals.session_day) AS session_day,
                 CASE
                   WHEN c.session_day IS NULL THEN 'not a trading day'
                   WHEN totals.session_day IS NULL THEN 'no data received'
                   WHEN conflicts.session_day IS NOT NULL THEN 'two versions of the same row'
                   WHEN bad_corrections.session_day IS NOT NULL THEN 'a correction was rejected'
                   WHEN abs(desk_weight - 1) > {WEIGHT_SUM_TOLERANCE}
                     OR abs(bench_weight - 1) > {WEIGHT_SUM_TOLERANCE}
                     THEN concat('incomplete: weights add up to desk ', round(desk_weight, 4),
                                 ', benchmark ', round(bench_weight, 4))
                 END AS problem
          FROM {t("trading_calendar")} c
          FULL OUTER JOIN totals ON totals.session_day = c.session_day
          LEFT JOIN conflicts ON conflicts.session_day = totals.session_day
          LEFT JOIN bad_corrections ON bad_corrections.session_day = totals.session_day
          WHERE coalesce(c.session_day, totals.session_day)
            <= (SELECT max(session_day) FROM totals)
        )
        SELECT session_day,
               CASE WHEN problem IS NOT NULL THEN 'held'
                    WHEN count(problem) OVER (ORDER BY session_day) > 0 THEN 'waiting'
                    ELSE 'published' END AS status,
               problem
        FROM days
        """


def silver_query(settings: Settings) -> str:
    return f"""
        SELECT l.session_day, l.sector, l.ret, l.desk_w, l.bench_w, l.revision,
               l.ingestion_ts, l.source, l.batch_id
        FROM {current_rows(settings)} l
        JOIN {settings.table("day_status")} d ON d.session_day = l.session_day
        WHERE d.status = 'published'
        """


def load_summary_query(settings: Settings) -> str:
    t = settings.table
    return f"""
        SELECT b.*, h.corrected_rows, d.*
        FROM (
          SELECT count(DISTINCT file_name) AS files, count(*) AS raw_rows,
                 count_if(quality_status <> '{ACCEPTED}') AS rejected_rows
          FROM {t("portfolio_bronze")}
        ) b CROSS JOIN (
          SELECT count_if(__END_AT IS NOT NULL) AS corrected_rows FROM {t("portfolio_history")}
        ) h CROSS JOIN (
          SELECT count_if(status = 'published') AS published_days,
                 count_if(status = 'held') AS held_days,
                 count_if(status = 'waiting') AS waiting_days,
                 max(CASE WHEN status = 'published' THEN session_day END) AS published_through
          FROM {t("day_status")}
        ) d
        """


# ---------------------------------------------------------------------- Check


def check_published(spark, settings: Settings, stage: int) -> str:
    """Compare the published tables with the plain-Python answer for this stage."""
    want = attribute(expected_rows(stage), OPENING_CAPITAL)
    daily = spark.table(settings.table("daily_performance")).orderBy("session_day").collect()
    if [row["session_day"] for row in daily] != want.days:
        last = daily[-1]["session_day"] if daily else None
        raise DataQualityError(
            f"Published {len(daily)} days to {last}; expected {len(want.days)} to {want.days[-1]}"
        )
    pairs = [
        *zip((row["desk_value"] for row in daily), want.desk_values, strict=True),
        *zip((row["benchmark_value"] for row in daily), want.benchmark_values, strict=True),
    ]
    sectors = spark.table(settings.table("sector_attribution")).collect()
    by_sector = want.by_sector()
    pairs += [(row["active_pnl"], by_sector[row["sector"]]) for row in sectors]
    pairs.append((sum(row["active_pnl"] for row in sectors), want.gap))
    worst = max(abs(got - expected) for got, expected in pairs)
    if len(sectors) != len(by_sector) or not worst < RECONCILIATION_TOLERANCE_USD:
        raise DataQualityError(f"Results differ from the reference by up to ${worst:.6f}")
    return (
        f"Stage {stage}: {len(daily)} days published to {want.days[-1]}, "
        f"gap ${want.gap:,.2f}, largest difference ${worst:.6f}"
    )
