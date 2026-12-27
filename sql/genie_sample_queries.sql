-- Verified answers to the Genie test questions, for checking the Agent in Phase 3.
-- SIMULATED DATA. Run `USE <catalog>.<schema>` first (notebook 00 prints the name).

-- Why did the desk underperform the benchmark in December?
SELECT
  sector,
  round(active_pnl, 2) AS active_pnl_usd
FROM monthly_sector_attribution
WHERE month = DATE'2025-12-01'
ORDER BY active_pnl;

-- Which sector was the largest drag? Show sector contribution ranked from worst to best.
SELECT
  sector,
  round(active_weight * 100, 1) AS active_weight_pct,
  round(active_pnl, 2) AS active_pnl_usd,
  round(sum(active_pnl) OVER (), 2) AS total_gap_usd
FROM sector_attribution
ORDER BY active_pnl;

-- How much did semiconductors contribute to the performance gap?
SELECT
  round(a.active_pnl, 2) AS semiconductor_usd,
  round(s.performance_gap_dollars, 2) AS gap_usd,
  round(a.active_pnl / s.performance_gap_dollars * 100, 1) AS share_of_gap_pct
FROM sector_attribution a
CROSS JOIN portfolio_summary s
WHERE a.sector = 'Semiconductors';

-- Show the five worst active-return days.
SELECT
  d.session_day,
  round(any_value(d.active_daily_return) * 100, 3) AS active_return_pct,
  min_by(a.sector, a.active_pnl) AS largest_drag
FROM daily_performance d
JOIN daily_sector_attribution a USING (session_day)
GROUP BY d.session_day
ORDER BY any_value(d.active_daily_return)
LIMIT 5;

-- What was the maximum desk drawdown?
SELECT
  session_day AS trough_day,
  round(desk_drawdown * 100, 2) AS desk_drawdown_pct
FROM daily_performance
ORDER BY desk_drawdown
LIMIT 1;

-- Compare desk and benchmark return for December.
SELECT
  round(desk_return * 100, 2) AS desk_return_pct,
  round(benchmark_return * 100, 2) AS benchmark_return_pct,
  round(active_return * 100, 2) AS active_return_pct,
  round(gap_change, 2) AS gap_change_usd
FROM monthly_performance
WHERE month = DATE'2025-12-01';

-- Which sectors were overweight versus the benchmark?
SELECT
  sector,
  desk_w,
  bench_w,
  round(active_weight, 4) AS active_weight,
  CASE
    WHEN active_weight > 0 THEN 'overweight'
    WHEN active_weight < 0 THEN 'underweight'
    ELSE 'neutral'
  END AS position
FROM portfolio_gold
WHERE session_day = (SELECT max(session_day) FROM portfolio_gold)
ORDER BY active_weight DESC;

-- Were there any data-quality issues in the source data?
SELECT
  raw_rows,
  duplicate_rows,
  null_return_rows,
  invalid_weight_rows,
  accepted_rows,
  rejected_rows
FROM data_quality_summary;
