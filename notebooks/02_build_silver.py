# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: validated observations
# MAGIC **SIMULATED DATA.** Bad rows go to `portfolio_quarantine` with a reason; nothing is
# MAGIC dropped silently. Critical checks then stop the run if any day is incomplete.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance import pipeline
from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
print(settings.namespace)

# COMMAND ----------

pipeline.build_silver(spark, settings)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quality summary

# COMMAND ----------

display(spark.table(settings.table("data_quality_summary")))

# COMMAND ----------

display(spark.table(settings.table("portfolio_quarantine")))
