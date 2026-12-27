# Data dictionary

All data is simulated. Returns, weights, contributions and drawdowns are fractions (`0.01` = 1%).
`*_pnl`, `*_value` and `*_gap` columns are US dollars.

## portfolio_bronze, portfolio_silver
One row per trading day and sector. Bronze also contains the two planted defects.

| Column | Meaning |
|---|---|
| session_day | Trading date |
| sector | Sector name |
| ret | Sector return that day |
| desk_w, bench_w | Desk and benchmark weight, constant through the year |
| ingestion_ts, source, batch_id | Lineage |

## portfolio_quarantine
Bronze columns plus `reject_reason`: `duplicate`, `null_key`, `null_return`, `invalid_return` or
`invalid_weight`. A row gets the first reason that applies.

## data_quality_summary
One row: `raw_rows`, a `*_rows` count per reason, `accepted_rows`, `rejected_rows`, `refreshed_at`.

## data_quality_checks
One row per critical check: `layer`, `check_name`, `passed`, `failures`, `detail`, `checked_at`.

## portfolio_gold
One row per trading day and sector.

| Column | Formula |
|---|---|
| active_weight | desk_w - bench_w |
| portfolio_ret | ret * desk_w |
| benchmark_ret | ret * bench_w |
| active_ret | ret * active_weight |

## daily_performance
One row per trading day.

| Column | Meaning |
|---|---|
| portfolio_daily_return, benchmark_daily_return, active_daily_return | Sum over sectors |
| desk_open_value, benchmark_open_value | Value before the day's return |
| desk_value, benchmark_value | Value after the day's return |
| performance_gap | desk_value - benchmark_value |
| desk_drawdown, benchmark_drawdown | Decline from the highest value so far, counting opening capital |

## daily_sector_attribution
`desk_pnl`, `benchmark_pnl` and `active_pnl` per trading day and sector. `active_pnl` sums to the gap.

## sector_attribution
One row per sector for the full period.

| Column | Meaning |
|---|---|
| portfolio_contribution, benchmark_contribution | P&L / opening capital; sums to each book's return |
| active_contribution | portfolio_contribution - benchmark_contribution |
| active_weight | Average active weight |
| desk_pnl, benchmark_pnl, active_pnl | The same contributions in dollars |

## portfolio_summary
One row for the full period.

| Column | Meaning |
|---|---|
| performance_gap_dollars | ending_desk_value - ending_benchmark_value |
| performance_gap_percent | desk_return - benchmark_return |
| max_desk_drawdown | Lowest `desk_drawdown` |
| best_day, worst_day | Days with the highest and lowest desk return |
| largest_positive_contributor, largest_negative_contributor | Sectors with the highest and lowest `active_pnl` |

## monthly_performance (view)
Compounded monthly returns, `closing_gap`, and `gap_change` over the month.

## monthly_sector_attribution (view)
P&L per month and sector. `active_pnl` sums to that month's `gap_change`.

# Incremental pipeline

These tables are in the incremental schema. The Gold tables there have the same columns as above. The monthly views,
`data_quality_summary` and `data_quality_checks` exist only in the main demo.

## portfolio_bronze, portfolio_quarantine
The columns above plus `revision` (1 for the first version of a row, higher for corrections) and `file_name`. Bronze
has `quality_status`; quarantine has the same value as `reject_reason`. Extra reasons: `unreadable` (a value didn't fit its
column) and `null_revision`. There is no `duplicate` reason, because repeats are harmless here.

## portfolio_history
Every accepted version of every row. `__START_AT` and `__END_AT` are revision numbers; `__END_AT` is empty on the
version in use.

## day_status
One row per trading day so far: `status` is `published`, `held` (it has a problem) or `waiting` (an earlier day is held).
`problem` gives the reason.

## load_summary
One row: `files`, `raw_rows`, `rejected_rows`, `corrected_rows`, `published_days`, `held_days`, `waiting_days`,
`published_through`.

## trading_calendar
One row per day the market was open in 2025.

# Scale test

These tables are in the scale-test schema. Names start with `original_` or `improved_`, and each table has the columns
described above plus `portfolio_id`. Portfolio 0 is the demo's desk.

## improved_portfolio_checked
Every raw row with its `quality_status`. The improved Silver and quarantine are views of this table.

## scale_results
One row per timing: `run_at`, `portfolios`, `raw_rows`, `design`, `repeat`, `step`, `seconds`.
