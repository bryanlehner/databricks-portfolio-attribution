# Databricks notebook source
# MAGIC %md
# MAGIC # Lehner Finance Intelligence Platform: setup
# MAGIC **SIMULATED DATA.** Creates the demo schema.
# MAGIC
# MAGIC Leave `catalog` blank to use the workspace default, and `schema` blank for a
# MAGIC private per-user schema. Use the same values in every notebook.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance import pipeline
from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
print(settings.namespace)

# COMMAND ----------

pipeline.create_schema(spark, settings)
