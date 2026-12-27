# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental demo: deliver files
# MAGIC **SIMULATED DATA.** Plays the part of the outside system that sends a file per trading day.
# MAGIC
# MAGIC | Stage | What arrives |
# MAGIC |---|---|
# MAGIC | 1 | January to November. Clears earlier files, so run the pipeline with a full refresh |
# MAGIC | 2 | December 1 to 12, with one row missing and one wrong return |
# MAGIC | 3 | The late row, the correction, and the rest of December |

# COMMAND ----------

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance import incremental
from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
dbutils.widgets.text("stage", "1")
stage = int(dbutils.widgets.get("stage"))
if stage not in incremental.STAGES:
    raise ValueError(f"stage must be one of {incremental.STAGES}")

# COMMAND ----------

landing = Path(f"/Volumes/{settings.catalog}/{settings.schema}/landing")
files = incremental.landing_files(stage)


def deliver(item) -> None:
    name, rows = item
    (landing / name).write_text("\n".join(json.dumps(row, default=str) for row in rows))


with ThreadPoolExecutor(16) as pool:
    if stage == 1:
        list(pool.map(Path.unlink, landing.glob("*.json")))
    list(pool.map(deliver, files.items()))
print(f"Stage {stage}: {len(files)} files, {sum(map(len, files.values()))} rows")
