-- Sector attribution and exposure queries.
-- SIMULATED DATA. Run `USE <catalog>.<schema>` first (notebook 00 prints the name).

-- Sector attribution, worst to best. The dollar column sums to the gap.
SELECT
  sector,
  round(active_weight * 100, 1) AS active_weight_pct,
  round(active_pnl, 2) AS active_pnl_usd,
  round(sum(active_pnl) OVER (), 2) AS total_gap_usd
FROM sector_attribution
ORDER BY active_pnl;

-- December only: which sectors moved the gap that month?
SELECT
  sector,
  round(active_pnl, 2) AS active_pnl_usd
FROM monthly_sector_attribution
WHERE month = DATE'2025-12-01'
ORDER BY active_pnl;

-- Active exposure: desk weight minus benchmark weight on the latest day.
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
