# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: raw observations
# MAGIC **SIMULATED DATA.** 250 trading days of 2025 for six sectors, plus two deliberate
# MAGIC defects: an exact duplicate and a row with a null return. Bronze keeps both.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance import pipeline
from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
print(settings.namespace)

# COMMAND ----------

pipeline.build_bronze(spark, settings)
display(spark.table(settings.table("portfolio_bronze")).limit(12))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The planted defects

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT session_day, sector, ret, count(*) AS copies
        FROM {settings.table("portfolio_bronze")}
        GROUP BY ALL
        HAVING count(*) > 1 OR ret IS NULL
        """
    )
)
