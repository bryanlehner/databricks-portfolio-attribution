"""Data-quality rules, written once as SQL expressions and shared by every layer."""

from __future__ import annotations

from .config import RECONCILIATION_TOLERANCE_USD, WEIGHT_SUM_TOLERANCE

# Columns that make two observations "the same". ingestion_ts is left out so a
# replayed row still counts as a duplicate when it arrives later.
BUSINESS_COLUMNS = ("session_day", "sector", "ret", "desk_w", "bench_w", "source", "batch_id")

ACCEPTED = "accepted"

# First match wins, so every raw row lands in exactly one bucket and
# raw rows = accepted rows + rejected rows always holds.
# NaN is tested explicitly because Spark orders NaN above every other number.
ROW_RULES = (
    ("duplicate", "_occurrence > 1"),
    ("null_key", "session_day IS NULL OR sector IS NULL"),
    ("null_return", "ret IS NULL OR isnan(ret)"),
    ("invalid_return", "ret < -1 OR ret = double('infinity')"),
    (
        "invalid_weight",
        "NOT coalesce(desk_w BETWEEN 0 AND 1 AND bench_w BETWEEN 0 AND 1, false)",
    ),
)

# The incremental feed has files and revisions. Repeats are harmless there: AUTO CDC keeps one
# row per key and revision, so it needs no duplicate rule.
FEED_RULES = (
    ("unreadable", "_rescued_data IS NOT NULL"),
    ("null_revision", "revision IS NULL"),
    *(rule for rule in ROW_RULES if rule[0] != "duplicate"),
)


def status_expression(rules=ROW_RULES) -> str:
    """SQL CASE expression that labels a row as accepted or with its reject reason."""
    whens = " ".join(f"WHEN {condition} THEN '{name}'" for name, condition in rules)
    return f"CASE {whens} ELSE '{ACCEPTED}' END"


# Dataset rules on Silver. Each query returns the offending groups; any result is
# a critical failure. Nothing is repaired: a missing sector or two conflicting
# returns would misstate performance, so the pipeline stops instead.
def silver_checks(key: str = "") -> tuple[tuple[str, str], ...]:
    """`key` is the column that separates portfolios, when Silver holds more than one."""
    columns = f"{key}, session_day" if key else "session_day"
    label = f"{key}, ' ', session_day" if key else "session_day"
    return (
        (
            "silver_not_empty",
            "SELECT 'no accepted rows' AS detail "
            "FROM (SELECT count(*) AS n FROM {silver}) WHERE n = 0",
        ),
        (
            "one_row_per_day_and_sector",
            f"SELECT concat({label}, ' ', sector) AS detail FROM {{silver}} "
            f"GROUP BY {columns}, sector HAVING count(*) > 1",
        ),
        (
            "daily_weights_sum_to_one",
            f"SELECT concat({label}, ' desk=', round(sum(desk_w), 6), "
            f"' bench=', round(sum(bench_w), 6)) AS detail FROM {{silver}} GROUP BY {columns} "
            f"HAVING abs(sum(desk_w) - 1) > {WEIGHT_SUM_TOLERANCE} "
            f"OR abs(sum(bench_w) - 1) > {WEIGHT_SUM_TOLERANCE}",
        ),
    )


# Checks on the finished build, after Gold. Again, any row returned is a critical failure.
BUILD_CHECKS = (
    (
        "every_layer_was_checked",
        "SELECT concat(layer, ' has no passing checks') AS detail "
        "FROM VALUES ('silver'), ('gold') AS expected(layer) "
        "WHERE layer NOT IN (SELECT layer FROM {data_quality_checks} WHERE passed)",
    ),
    (
        "no_earlier_check_failed",
        "SELECT concat(layer, ' ', check_name) AS detail FROM {data_quality_checks} "
        "WHERE layer IN ('silver', 'gold') AND NOT passed",
    ),
    (
        "every_silver_day_is_in_gold",
        "SELECT concat(session_day, ' missing') AS detail "
        "FROM (SELECT DISTINCT session_day FROM {portfolio_silver}) s "
        "LEFT ANTI JOIN {daily_performance} d USING (session_day)",
    ),
    (
        "monthly_attribution_reconciles",
        "SELECT concat(p.month, ' off by $', round(coalesce(a.pnl, 0) - p.gap_change, 4)) "
        "AS detail "
        "FROM {monthly_performance} p LEFT JOIN "
        "(SELECT month, sum(active_pnl) AS pnl FROM {monthly_sector_attribution} GROUP BY month) a "
        "ON a.month = p.month "
        f"WHERE NOT abs(coalesce(a.pnl, 0) - p.gap_change) < {RECONCILIATION_TOLERANCE_USD}",
    ),
)


class DataQualityError(RuntimeError):
    """A critical check failed. Details are in the data_quality_checks table."""
