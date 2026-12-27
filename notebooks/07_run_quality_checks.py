# Databricks notebook source
# MAGIC %md
# MAGIC # Final quality gate
# MAGIC **SIMULATED DATA.** Checks the finished build as a whole: every Silver and Gold check ran
# MAGIC and passed, no trading day went missing, and the monthly views agree with the daily tables.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance import pipeline
from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
print(settings.namespace)

# COMMAND ----------

pipeline.verify_build(spark, settings)

# COMMAND ----------

display(spark.table(settings.table("data_quality_checks")).orderBy("checked_at"))
