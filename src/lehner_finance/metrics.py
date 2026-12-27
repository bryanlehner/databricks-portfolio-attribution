"""Performance maths in plain Python.

This is an independent reference for the Spark tables: tests and the Gold
quality gate recompute results here and compare. Keep it free of Spark.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence


def compound(returns: Iterable[float], opening: float) -> list[float]:
    """Closing account value after each daily return."""
    values = []
    value = opening
    for ret in returns:
        value *= 1.0 + ret
        values.append(value)
    return values


def opening_values(closing: Sequence[float], opening: float) -> list[float]:
    """Account value at the start of each day."""
    return [opening, *closing[:-1]] if closing else []


def drawdowns(values: Iterable[float], opening: float) -> list[float]:
    """Decline from the running peak. Opening capital is the first peak."""
    peak = opening
    result = []
    for value in values:
        peak = max(peak, value)
        result.append(value / peak - 1.0)
    return result
