-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Demo queries
-- MAGIC **SIMULATED DATA.** Attach this notebook to a SQL warehouse. Set the `namespace` parameter to the
-- MAGIC catalog and schema printed by notebook 00.

-- COMMAND ----------

-- Performance summary: desk versus benchmark for the full period.
SELECT
  start_date,
  end_date,
  round(desk_return * 100, 2) AS desk_return_pct,
  round(benchmark_return * 100, 2) AS benchmark_return_pct,
  round(performance_gap_dollars, 2) AS gap_usd,
  round(max_desk_drawdown * 100, 2) AS max_drawdown_pct,
  largest_negative_contributor
FROM IDENTIFIER(:namespace || '.portfolio_summary');

-- COMMAND ----------

-- Sector attribution, worst to best. The dollar column sums to the gap.
SELECT
  sector,
  round(active_weight * 100, 1) AS active_weight_pct,
  round(active_pnl, 2) AS active_pnl_usd,
  round(sum(active_pnl) OVER (), 2) AS total_gap_usd
FROM IDENTIFIER(:namespace || '.sector_attribution')
ORDER BY active_pnl;

-- COMMAND ----------

-- Five worst active-return days, with the sector that hurt most each day.
SELECT
  d.session_day,
  round(any_value(d.active_daily_return) * 100, 3) AS active_return_pct,
  min_by(a.sector, a.active_pnl) AS largest_drag
FROM IDENTIFIER(:namespace || '.daily_performance') d
JOIN IDENTIFIER(:namespace || '.daily_sector_attribution') a USING (session_day)
GROUP BY d.session_day
ORDER BY any_value(d.active_daily_return)
LIMIT 5;

-- COMMAND ----------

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
FROM IDENTIFIER(:namespace || '.portfolio_gold')
WHERE session_day = (SELECT max(session_day) FROM IDENTIFIER(:namespace || '.portfolio_gold'))
ORDER BY active_weight DESC;

-- COMMAND ----------

-- Data quality: defects found in Bronze versus rows accepted by Silver.
SELECT
  raw_rows,
  duplicate_rows,
  null_return_rows,
  invalid_weight_rows,
  accepted_rows,
  rejected_rows
FROM IDENTIFIER(:namespace || '.data_quality_summary');
