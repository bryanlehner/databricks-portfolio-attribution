"""Deterministic generator for the simulated portfolio. Standard library only."""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from .config import SIMULATION_SEED, SIMULATION_YEAR, SOURCE_NAME


@dataclass(frozen=True)
class Sector:
    name: str
    desk_w: float
    bench_w: float
    beta: float  # sensitivity to the shared market factor
    drift: float  # average daily return beyond the market factor
    vol: float  # sector-specific daily volatility


SECTORS = (
    Sector("Semiconductors", 0.30, 0.20, 1.40, 0.0000, 0.0100),
    Sector("Software", 0.22, 0.20, 1.15, 0.0002, 0.0070),
    Sector("Banks", 0.12, 0.16, 0.95, 0.0000, 0.0060),
    Sector("Energy", 0.10, 0.08, 0.70, 0.0000, 0.0090),
    Sector("Healthcare", 0.12, 0.20, 0.60, 0.0000, 0.0050),
    Sector("Industrials", 0.14, 0.16, 0.95, 0.0000, 0.0050),
)

MARKET_DRIFT = 0.0004
MARKET_VOL = 0.0070

# The demo's story: the desk is overweight semiconductors when they sell off
# in the final month. Added to every December semiconductor return.
SHOCK_SECTOR = "Semiconductors"
SHOCK_MONTH = 12
SHOCK_DAILY_RETURN = -0.0140

# Full-day US equity market closures in 2025.
MARKET_HOLIDAYS_2025 = frozenset(
    date(2025, month, day)
    for month, day in (
        (1, 1), (1, 9), (1, 20), (2, 17), (4, 18), (5, 26),
        (6, 19), (7, 4), (9, 1), (11, 27), (12, 25),
    )
)  # fmt: skip


def trading_days(year: int = SIMULATION_YEAR) -> list[date]:
    if year != 2025:
        raise ValueError("Only the 2025 holiday calendar is defined")
    days = (date(year, 1, 1) + timedelta(days=n) for n in range(365))
    return [d for d in days if d.weekday() < 5 and d not in MARKET_HOLIDAYS_2025]


def clean_observations(seed: int = SIMULATION_SEED) -> list[dict]:
    """One row per trading day and sector, without defects."""
    rng = random.Random(seed)
    rows = []
    for day in trading_days():
        market = rng.gauss(MARKET_DRIFT, MARKET_VOL)
        for sector in SECTORS:
            ret = sector.beta * market + rng.gauss(sector.drift, sector.vol)
            if sector.name == SHOCK_SECTOR and day.month == SHOCK_MONTH:
                ret += SHOCK_DAILY_RETURN
            rows.append(
                {
                    "session_day": day,
                    "sector": sector.name,
                    "ret": round(ret, 8),
                    "desk_w": sector.desk_w,
                    "bench_w": sector.bench_w,
                }
            )
    return rows


def bronze_observations(ingestion_ts: datetime, seed: int = SIMULATION_SEED) -> list[dict]:
    """The raw feed: clean rows plus two deliberate defects.

    1. an exact duplicate of an existing row
    2. an extra row, for a day and sector already present, whose return is null

    Both are *extra* rows, so removing them leaves every day with six sectors.
    """
    rows = clean_observations(seed)
    rows.append(dict(rows[len(rows) // 3]))
    rows.append({**rows[2 * len(rows) // 3], "ret": None})
    lineage = {
        "ingestion_ts": ingestion_ts,
        "source": SOURCE_NAME,
        "batch_id": f"sim-{SIMULATION_YEAR}-seed{seed}",
    }
    return [{**row, **lineage} for row in rows]
