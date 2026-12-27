"""Sector attribution in plain Python (the reference for the Spark tables).

Each day's profit or loss is measured on each book's own opening value:

    desk_pnl      = desk_open  * desk_w  * ret
    benchmark_pnl = bench_open * bench_w * ret
    active_pnl    = desk_pnl - benchmark_pnl

A book's daily P&L sums to its change in value, so summing active_pnl over
every sector and day telescopes to the final desk-minus-benchmark gap exactly.
Summing the percentage active_ret would not, because it ignores compounding.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date

from .metrics import compound, opening_values


@dataclass(frozen=True)
class Attribution:
    days: list[date]
    desk_values: list[float]
    benchmark_values: list[float]
    active_pnl: dict[tuple[date, str], float]

    @property
    def gap(self) -> float:
        return self.desk_values[-1] - self.benchmark_values[-1]

    def by_sector(self) -> dict[str, float]:
        totals: dict[str, float] = defaultdict(float)
        for (_, sector), pnl in self.active_pnl.items():
            totals[sector] += pnl
        return dict(totals)


def attribute(rows: Iterable[Mapping], opening: float) -> Attribution:
    """Compound both books and attribute the gap from clean observations."""
    by_day: dict[date, list[Mapping]] = defaultdict(list)
    for row in rows:
        by_day[row["session_day"]].append(row)
    days = sorted(by_day)

    desk = compound((sum(r["ret"] * r["desk_w"] for r in by_day[d]) for d in days), opening)
    bench = compound((sum(r["ret"] * r["bench_w"] for r in by_day[d]) for d in days), opening)

    active_pnl = {}
    for day, desk_open, bench_open in zip(
        days, opening_values(desk, opening), opening_values(bench, opening), strict=True
    ):
        for r in by_day[day]:
            active_pnl[(day, r["sector"])] = r["ret"] * (
                desk_open * r["desk_w"] - bench_open * r["bench_w"]
            )
    return Attribution(days, desk, bench, active_pnl)
