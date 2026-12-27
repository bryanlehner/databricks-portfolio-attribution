-- Portfolio performance queries.
-- SIMULATED DATA. Run `USE <catalog>.<schema>` first (notebook 00 prints the name).

-- Performance summary: desk versus benchmark for the full period.
SELECT
  start_date,
  end_date,
  round(desk_return * 100, 2) AS desk_return_pct,
  round(benchmark_return * 100, 2) AS benchmark_return_pct,
  round(performance_gap_dollars, 2) AS gap_usd,
  round(max_desk_drawdown * 100, 2) AS max_drawdown_pct,
  largest_negative_contributor
FROM portfolio_summary;

-- Performance by month. The desk leads until December.
SELECT
  month,
  round(desk_return * 100, 2) AS desk_return_pct,
  round(benchmark_return * 100, 2) AS benchmark_return_pct,
  round(active_return * 100, 2) AS active_return_pct,
  round(closing_gap, 2) AS closing_gap_usd
FROM monthly_performance
ORDER BY month;

-- Five worst active-return days, with the sector that hurt most each day.
SELECT
  d.session_day,
  round(any_value(d.active_daily_return) * 100, 3) AS active_return_pct,
  min_by(a.sector, a.active_pnl) AS largest_drag
FROM daily_performance d
JOIN daily_sector_attribution a USING (session_day)
GROUP BY d.session_day
ORDER BY any_value(d.active_daily_return)
LIMIT 5;

-- Maximum desk drawdown and the day it bottomed.
SELECT
  session_day AS trough_day,
  round(desk_drawdown * 100, 2) AS desk_drawdown_pct
FROM daily_performance
ORDER BY desk_drawdown
LIMIT 1;
