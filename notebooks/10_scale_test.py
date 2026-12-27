# Databricks notebook source
# MAGIC %md
# MAGIC # Scale test: where does the design slow down?
# MAGIC **SIMULATED DATA.** Builds the same results for many simulated portfolios with the original
# MAGIC design and an improved one, times both, and checks both. The order alternates between
# MAGIC repeats, so neither design always benefits from data the other has already read.

# COMMAND ----------

import os
import sys
from datetime import datetime, timezone
from statistics import median

sys.path.insert(0, os.path.abspath("../src"))

from dataclasses import replace

from lehner_finance import pipeline, scale
from lehner_finance.config import notebook_settings

for name, default in (("portfolios", "10"), ("repeats", "1"), ("python_check_limit", "1000")):
    dbutils.widgets.text(name, default)
portfolios, repeats, python_check_limit = (
    int(dbutils.widgets.get(name)) for name in ("portfolios", "repeats", "python_check_limit")
)
base = replace(notebook_settings(spark, dbutils), key=scale.KEY)

# COMMAND ----------

pipeline.create_schema(spark, base)
scale.build_feed(spark, base, portfolios)
designs = {}
for name in ("original", "improved"):
    designs[name] = replace(base, prefix=f"{name}_")
    spark.sql(
        f"CREATE OR REPLACE VIEW {designs[name].table('portfolio_bronze')} "
        f"AS SELECT * FROM {base.table('portfolio_bronze')}"
    )
raw_rows = spark.table(base.table("portfolio_bronze")).count()
print(f"{portfolios:,} portfolios, {raw_rows:,} raw rows")

# COMMAND ----------

measured = []
sampled = scale.sample(portfolios)
for repeat in range(repeats):
    for name in list(designs)[:: 1 if repeat % 2 == 0 else -1]:
        design, clock = designs[name], scale.Stopwatch()
        if name == "original":
            scale.build_original(spark, design, clock)
            if portfolios <= python_check_limit:
                with clock.time("check"):
                    scale.check_in_python(spark, design)
        else:
            scale.build_improved(spark, design, clock)
            with clock.time("check"):
                scale.check_in_sql(spark, design)
                scale.check_in_python(spark, design, sampled)
        for i in range(5):
            with clock.time("lookup"):
                rows = scale.lookup(spark, design, (repeat * 5 + i + 1) * 7919 % portfolios)
            assert len(rows) == 72
        if name == "improved":
            scale.correct_weights(spark, design, sampled[1:], clock)
        # Outside the timings: both designs must be right, corrections included.
        scale.check_in_sql(spark, design)
        worst = scale.check_in_python(spark, design, sampled)
        measured += [(name, repeat, step, seconds) for step, seconds in clock.steps]
        print(name, repeat, [(s, round(t, 1)) for s, t in clock.steps], f"worst ${worst:.6f}")

# COMMAND ----------

gap = (
    spark.table(designs["original"].table("portfolio_summary"))
    .where(f"{scale.KEY} = 0")
    .first()["performance_gap_dollars"]
)
print(f"Portfolio 0 is the demo's desk: gap ${gap:,.2f}")

now = datetime.now(timezone.utc)
rows = [(now, portfolios, raw_rows, *row) for row in measured]
spark.createDataFrame(
    rows,
    "run_at TIMESTAMP, portfolios INT, raw_rows BIGINT, design STRING, repeat INT, step STRING, "
    "seconds DOUBLE",
).write.mode("append").saveAsTable(base.table("scale_results"))

lines = [f"{portfolios:,} portfolios, {raw_rows:,} rows, {repeats} repeats, gap ${gap:,.2f}"]
for name in designs:
    for step in dict.fromkeys(step for design, _, step, _ in measured if design == name):
        times = [t for design, _, s, t in measured if (design, s) == (name, step)]
        lines.append(
            f"{name} {step}: median {median(times):.1f}s ({min(times):.1f} to {max(times):.1f})"
        )
print("\n".join(lines))
dbutils.notebook.exit("\n".join(lines))
