# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: performance and attribution
# MAGIC **SIMULATED DATA.** Builds the business tables, then recomputes the results in plain
# MAGIC Python and fails the run if they differ by a cent or more.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance import pipeline
from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
print(settings.namespace)

# COMMAND ----------

pipeline.build_gold(spark, settings, sql_dir="../sql")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Headline results

# COMMAND ----------

display(spark.table(settings.table("portfolio_summary")))

# COMMAND ----------

display(spark.table(settings.table("sector_attribution")).orderBy("active_pnl"))

# COMMAND ----------

display(spark.table(settings.table("data_quality_checks")))
