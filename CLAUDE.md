# Lehner Finance Intelligence Platform

Databricks portfolio-attribution demo. The data is simulated and must be labeled that way.

## Commands (Linux, macOS or WSL)
- Set up: `bash scripts/setup_local_env.sh`
- Rebuild the demo: `~/.venvs/lehner-finance/bin/python scripts/run_local.py`
- Test: `~/.venvs/lehner-finance/bin/python -m pytest`

## Layout
- `src/lehner_finance/pipeline.py` is the only module that builds tables; notebooks stay thin.
- `quality.py` holds every data-quality rule.
- `attribution.py` and `metrics.py` are the plain-Python reference that Gold is checked against. Keep
  them independent of Spark, and don't change them just to make a failing check pass.
- `resources/dashboard/` holds the AI/BI dashboard. After editing it in Databricks, export it back here.
- `resources/jobs.yml`, `resources/incremental.yml` and `databricks.yml` define the jobs. Set `BUNDLE_VAR_catalog` first. The bundle uploads only `notebooks/`, `sql/` and `src/`;
  never add `private/`. Deploy with `databricks bundle deploy`, not by editing the job in Databricks.
- `src/incremental_pipeline.py` is a Lakeflow Declarative Pipeline and an exception to the `pipeline.py` rule. Its logic is in
  `incremental.py`, and it reuses `gold_queries` from `pipeline.py`. Keep both loads ending at the same gap.
- `src/lehner_finance/scale.py` is the scale test, and also builds tables. `resources/scale_test.yml` runs it. Large runs count
  toward Free Edition's usage limit, so step the size up. Record results in `docs/architecture.md`, including what didn't help.
- `resources/genie/` holds the Genie Agent and its test questions. After changing it, run `scripts/genie_agent.py test`
  and read the answers in `docs/genie_tests.md`. It must only use the simulated tables.

## Rules
- Attribution must match the desk-minus-benchmark gap to within $0.01.
- Never commit or upload anything in `private/`, and don't loosen the private section of `.gitignore`.
- Never hard-code a catalog, workspace URL or credential.
- Don't repair bad data silently: quarantine the row or fail the run.
- Avoid `sparkContext`, RDDs and `.cache()` in `src/` and `notebooks/`; serverless compute doesn't support them.
