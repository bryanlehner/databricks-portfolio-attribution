# Lehner Finance Intelligence Platform

**Why did the desk fall behind its benchmark?** A Databricks lakehouse demo that takes raw portfolio data
through Bronze, Silver and Gold, and explains the performance gap to the cent.

> **SIMULATED DATA.** The desk, its positions and its results are fictional. Nothing here is a real fund,
> client performance or investment advice.

![Desk versus benchmark account value, and each sector's contribution to the gap](docs/images/portfolio_review.png)

| 2025, $1,000,000 opening capital | Desk | Benchmark | Gap |
|---|---|---|---|
| Ending value | $958,512.52 | $977,892.11 | -$19,379.59 |
| Return | -4.15% | -2.21% | -1.94% |

Sector attribution adds up to the same -$19,379.59. The largest drag is semiconductors, at -$10,861.

The desk was still $17,362 ahead at the end of November. It was overweight semiconductors when they sold off in
December.

## What broke at 30 million rows

The original design recalculated every row in Python to check the results. At 30 million rows that check crashed; Spark
was fine. Now SQL checks every portfolio and Python checks a sample of 100, in 5.9 seconds. Correcting 99 portfolios takes
10.2 seconds instead of 63.5, because only those are rebuilt. Two other changes barely helped.

[Timings](#scale-test) · [What was slow, and what didn't help](docs/architecture.md#scale-test)

## What it demonstrates

- **Medallion pipeline** in PySpark, Spark SQL and Delta
- **Data quality**: bad rows are quarantined with a reason, and incomplete days stop the run
- **Financial attribution** that reconciles to the real dollar gap, for the year and for every month
- **Incremental loading** of new files only, with late and corrected data handled
- **A scale test** on 30 million rows, with before and after timings
- **Independent verification**: Gold is recomputed in plain Python before a run can succeed
- **Portability**: catalog, schema and environment are parameters, and the same notebooks run locally

```text
Simulated feed ─► Bronze ─► quality rules ─► Silver ─► Gold ─► SQL / analysis
                                  └─► quarantine         └─► reconciliation gate
```

More detail: [architecture](docs/architecture.md), [data dictionary](docs/data_dictionary.md),
[Genie test results](docs/genie_tests.md).

## Run in Databricks

1. Add this folder to your workspace, as a Git folder or by importing it. Keep the folder layout.
2. Attach serverless or any Unity Catalog compute.
3. Run these notebooks in order:

| Notebook | Result |
|---|---|
| `notebooks/00_setup.py` | Creates the schema and prints its name |
| `notebooks/01_generate_bronze.py` | Raw data with two planted defects |
| `notebooks/02_build_silver.py` | Clean data, quarantine and quality report |
| `notebooks/03_build_gold.py` | Performance, attribution and summary |
| `notebooks/07_run_quality_checks.py` | Final check of the whole build |
| `notebooks/04_portfolio_analysis.py` | Results and chart |
| `notebooks/05_demo_queries.sql` | Five demo queries. Attach a SQL warehouse and set the `namespace` parameter to the name from notebook 00 |

Each Python notebook has three optional widgets. Use the same values in every notebook.

| Widget | If left blank |
|---|---|
| `catalog` | The workspace's current catalog |
| `schema` | `lf_demo_<user hash>` in dev, `lehner_finance_<environment>` elsewhere |
| `environment` | `dev` |

You need permission to create a schema in the chosen catalog. Every run replaces the demo's tables.

## Dashboard

[`portfolio_intelligence.lvdash.json`](resources/dashboard/portfolio_intelligence.lvdash.json) is an AI/BI
dashboard with four pages: Executive Overview, Attribution, Risk and Data Quality. Create it after the notebooks
have run, using the catalog and schema printed by notebook 00:

```bash
databricks lakeview create --display-name "Lehner Finance — Portfolio Intelligence" \
  --warehouse-id <warehouse-id> --dataset-catalog <catalog> --dataset-schema <schema> \
  --serialized-dashboard "$(cat resources/dashboard/portfolio_intelligence.lvdash.json)"
```

The date filter recalculates every performance figure for the chosen dates. The sector filter changes only the
sector charts, and neither affects the Data Quality page or the latest-day weights.

## Job

A Lakeflow Job rebuilds everything in order. It is defined in [`jobs.yml`](resources/jobs.yml) and deployed by
[`databricks.yml`](databricks.yml), a Declarative Automation Bundle:

```text
setup → generate_bronze → validate_and_build_silver → build_gold → run_quality_checks → refresh_analytics
```

The bundle needs to know which catalog to use, so set it once per terminal:

```bash
export BUNDLE_VAR_catalog=<catalog>
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev portfolio_refresh
```

It has no schedule, so it runs only when started. A failed check stops the run and skips every later step. Bad
source data stops at Silver, so Gold and the dashboard's performance figures keep their last good values.

To see it fail safely, use a throwaway schema, remove one real row, then run the remaining steps. The run stops with
`daily_weights_sum_to_one (2025-06-02 desk=0.88 bench=0.84)`:

```bash
databricks bundle run portfolio_refresh --params schema=lf_job_failtest --only setup,generate_bronze
# In a SQL editor:
#   DELETE FROM lf_job_failtest.portfolio_bronze WHERE session_day = '2025-06-02' AND sector = 'Banks'
databricks bundle run portfolio_refresh --params schema=lf_job_failtest --only validate_and_build_silver+
# In a SQL editor, when finished:
#   DROP SCHEMA lf_job_failtest CASCADE
```

## Incremental loading

The scheduled job rebuilds everything. This second pipeline loads only files it hasn't seen, in its own schema, and
ends with the same -$19,379.59 gap. It uses Auto Loader, AUTO CDC and a Lakeflow Declarative Pipeline
([`incremental_pipeline.py`](src/incremental_pipeline.py), [`incremental.yml`](resources/incremental.yml)).

The simulated feed arrives in three stages:

| Stage | What arrives | New rows read | Published through | Gap |
|---|---|---|---|---|
| 1 | January to November | 1,370 | November 28 | $17,361.81 |
| 2 | December 1 to 12, with one row missing and one return wrong | 59 | December 8 | $10,580.15 |
| 3 | The late row, the correction, and the rest of December | 74 | December 31 | -$19,379.59 |

At stage 2, December 9 is incomplete, so it is held with a reason. The three days after it wait, because returns
compound. At stage 3 the late row releases them, and the corrected return changes every value from December 3 on. The
replaced value stays in `portfolio_history`. After each stage, a separate Python calculation must agree to the cent.

```bash
databricks bundle run incremental_load --params stage=2
databricks bundle run incremental_load --params stage=3
```

To start again from stage 1, or to run it for the first time:

```bash
databricks bundle run incremental_load --params stage=1 --only land_files
databricks bundle run incremental_tables --full-refresh-all
databricks bundle run incremental_load --params stage=1 --only check_results
```

Run the stages in order. The stage 1 reset clears the delivered files and rebuilds the tables.

## Scale test

The demo has 1,500 rows. To see what breaks as it grows, the same Gold SQL was run for up to 20,000 simulated
portfolios (30 million rows) on Databricks Free Edition serverless compute, December 27, 2026.

| At 30 million rows | Original design | Improved design |
|---|---|---|
| Apply a correction to 99 portfolios | 63.5 s (rebuild everything) | **10.2 s** (rebuild only those) |
| Check the results | Crashed (Python, every row) | **5.9 s** (every portfolio in SQL, 100 in Python) |
| Build Silver and Gold | 63.5 s | 58.1 s |
| Look up one portfolio | 0.5 s | 0.5 s |
| Storage | about 1.7 GB | about 1 GB (45% less) |

Times are medians of three runs, with Silver and Gold added together for builds. The crash was seen in one run, 18
minutes after it started. Portfolio 0 is the demo's desk, and its gap is still -$19,379.59.

[What was slow, and what didn't help](docs/architecture.md#scale-test).

```bash
databricks bundle run scale_test --params portfolios=1000             # 1.5 million rows, about 2 minutes
databricks bundle run scale_test --params portfolios=20000,repeats=3  # 30 million rows, about 8 minutes
```

Large runs count toward Free Edition's usage limit. Going over it stops all compute for the rest of the day.

## Genie Agent

The Lehner Finance Portfolio Analyst answers plain-English questions such as "Why did the desk underperform in
December?". It reads only the simulated Gold tables. Its column descriptions, rules and example queries are in
[`portfolio_analyst.json`](resources/genie/portfolio_analyst.json).

```bash
python scripts/genie_agent.py deploy --catalog <catalog> --schema <schema> --warehouse <warehouse-id>
python scripts/genie_agent.py test --catalog <catalog> --schema <schema> --warehouse <warehouse-id> --space <space-id>
```

Genie is not the source of truth, so [its answers are tested](docs/genie_tests.md) against verified SQL. The first
round found it rounding -13.9958% to -13.99% in its written answer even though its query was right, so it now does
all rounding in SQL and the test checks the wording too.

To put an Ask Genie button on the dashboard, add
`"genieSpace": {"isEnabled": true, "overrideId": "<space-id>", "enablementMode": "ENABLED"}` to its `uiSettings`.

## Run locally

Needs Linux, macOS or WSL with Python 3.11 or later. The first setup downloads about 500 MB (Spark and a
private Java runtime) into `~/.venvs/lehner-finance`; nothing is installed system-wide.

```bash
bash scripts/setup_local_env.sh
~/.venvs/lehner-finance/bin/python scripts/run_local.py
```

The second command runs notebooks 00 to 04 against a temporary Delta warehouse and refreshes the chart above.

## Test

```bash
~/.venvs/lehner-finance/bin/python -m pytest
```

Local Spark is slow to start, so allow several minutes.

The tests build real Delta tables. They cover the planted defects, each rejection rule, the financial
calculations, reconciliation, every SQL file and every dashboard query.

## SQL examples

- [portfolio_metrics.sql](sql/portfolio_metrics.sql): performance, months, worst days, drawdown
- [attribution.sql](sql/attribution.sql): sector ranking, December, active weights
- [genie_sample_queries.sql](sql/genie_sample_queries.sql): checked answers to the planned Genie questions

## Status

Built and running on Databricks Free Edition: the pipeline and its job, the incremental pipeline, the dashboard and
the Genie Agent. The dashboard's queries are checked against Gold.

Not built yet: a production target, alerts when a run fails or a day is held, access rules per team, and the dashboard as
part of the bundle.

Built by [Bryan Lehner](https://github.com/bryanlehner) with Claude Code as an AI coding assistant.
