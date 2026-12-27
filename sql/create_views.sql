-- Monthly rollups over Gold. SIMULATED DATA.
-- Run by notebook 03 after the Gold tables are built.

CREATE OR REPLACE VIEW monthly_performance
COMMENT 'SIMULATED DATA. Compounded desk and benchmark return per calendar month.'
AS
SELECT
  CAST(date_trunc('MONTH', session_day) AS DATE) AS month,
  max_by(desk_value, session_day) / min_by(desk_open_value, session_day) - 1 AS desk_return,
  max_by(benchmark_value, session_day) / min_by(benchmark_open_value, session_day) - 1
    AS benchmark_return,
  max_by(desk_value, session_day) / min_by(desk_open_value, session_day)
    - max_by(benchmark_value, session_day) / min_by(benchmark_open_value, session_day)
    AS active_return,
  max_by(performance_gap, session_day) AS closing_gap,
  max_by(performance_gap, session_day)
    - min_by(desk_open_value - benchmark_open_value, session_day) AS gap_change
FROM daily_performance
GROUP BY 1;

-- active_pnl sums across sectors to monthly_performance.gap_change.
CREATE OR REPLACE VIEW monthly_sector_attribution
COMMENT 'SIMULATED DATA. Dollar contribution to the performance gap per month and sector.'
AS
SELECT
  CAST(date_trunc('MONTH', session_day) AS DATE) AS month,
  sector,
  avg(active_weight) AS active_weight,
  sum(desk_pnl) AS desk_pnl,
  sum(benchmark_pnl) AS benchmark_pnl,
  sum(active_pnl) AS active_pnl
FROM daily_sector_attribution
GROUP BY 1, 2;
