# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental demo: check the result
# MAGIC **SIMULATED DATA.** Works out the right answer for this stage in plain Python and fails if
# MAGIC the published tables differ by a cent or more.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance import incremental
from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
dbutils.widgets.text("stage", "1")

# COMMAND ----------

display(spark.table(settings.table("load_summary")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Days not published yet, and why

# COMMAND ----------

display(spark.table(settings.table("day_status")).where("status <> 'published'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Corrected rows: what we used before, and what we use now

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT session_day, sector, revision, ret, file_name, __END_AT IS NULL AS in_use
        FROM {settings.table("portfolio_history")}
        QUALIFY count(*) OVER (PARTITION BY session_day, sector) > 1
        ORDER BY session_day, sector, revision
        """
    )
)

# COMMAND ----------

result = incremental.check_published(spark, settings, int(dbutils.widgets.get("stage")))
print(result)
dbutils.notebook.exit(result)
