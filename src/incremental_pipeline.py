"""Lakeflow Declarative Pipeline: loads only new files. SIMULATED DATA.

Auto Loader reads each file once. AUTO CDC applies corrections and keeps the replaced values.
The rules and SQL live in lehner_finance, shared with the batch build.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from lehner_finance import incremental
from lehner_finance.config import Settings
from lehner_finance.pipeline import TABLE_COMMENTS, gold_queries
from lehner_finance.quality import ACCEPTED, FEED_RULES, status_expression
from lehner_finance.simulation import trading_days

settings = Settings(spark.conf.get("demo.catalog"), spark.conf.get("demo.schema"))
LANDING = spark.conf.get("demo.landing")


def label(text: str) -> str:
    return f"{settings.data_label}. {text}."


# Counts each rule in the pipeline's own quality view. Bad rows are kept and labelled, not dropped.
@dp.table(name="portfolio_bronze", comment=label("Every row received, with its file and quality"))
@dp.expect_all({name: f"quality_status <> '{name}'" for name, _ in FEED_RULES})
def portfolio_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(incremental.FEED_SCHEMA)
        .load(LANDING)
        .withColumn("file_name", F.col("_metadata.file_name"))
        .withColumn("ingestion_ts", F.col("_metadata.file_modification_time"))
        .withColumn("quality_status", F.expr(status_expression(FEED_RULES)))
    )


@dp.table(name="portfolio_quarantine", comment=label(TABLE_COMMENTS["portfolio_quarantine"]))
def portfolio_quarantine():
    return (
        spark.readStream.table("portfolio_bronze")
        .where(F.col("quality_status") != ACCEPTED)
        .withColumnRenamed("quality_status", "reject_reason")
    )


@dp.temporary_view(name="accepted_rows")
def accepted_rows():
    return (
        spark.readStream.table("portfolio_bronze")
        .where(F.col("quality_status") == ACCEPTED)
        .drop("quality_status", "_rescued_data")
    )


dp.create_streaming_table(
    name="portfolio_history",
    comment=label("Every version of every row; __END_AT is empty on the current one"),
)
dp.create_auto_cdc_flow(
    target="portfolio_history",
    source="accepted_rows",
    keys=["session_day", "sector"],
    sequence_by="revision",
    stored_as_scd_type=2,
)


@dp.materialized_view(name="trading_calendar", comment=label("Days the market was open in 2025"))
def trading_calendar():
    return spark.createDataFrame([(day,) for day in trading_days()], "session_day DATE")


def publish(name: str, comment: str, query: str) -> None:
    @dp.materialized_view(name=name, comment=label(comment))
    def table():
        return spark.sql(query)


accepted = (
    f"(SELECT * FROM {settings.table('portfolio_bronze')} WHERE quality_status = '{ACCEPTED}')"
)
publish(
    "day_status",
    "Whether each day is published, held or waiting, and why",
    incremental.day_status_query(settings, accepted),
)
publish("portfolio_silver", TABLE_COMMENTS["portfolio_silver"], incremental.silver_query(settings))
for gold_name, gold_query in gold_queries(settings).items():
    publish(gold_name, TABLE_COMMENTS[gold_name], gold_query)
publish(
    "load_summary",
    "One row: what was received, rejected, corrected and published",
    incremental.load_summary_query(settings),
)
