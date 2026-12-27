from datetime import datetime, timezone
from pathlib import Path

import pytest

from lehner_finance import pipeline
from lehner_finance.config import Settings
from lehner_finance.simulation import bronze_observations

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
INGESTED_AT = datetime(2026, 1, 2, tzinfo=timezone.utc)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from local_spark import create_session

    session = create_session(tmp_path_factory.mktemp("warehouse"))
    yield session
    session.stop()


@pytest.fixture
def raw_rows():
    """The standard Bronze feed, safe to modify."""
    return bronze_observations(INGESTED_AT)


@pytest.fixture(scope="session")
def demo(spark):
    """The standard demo, built once. Tests must only read from it."""
    settings = Settings("spark_catalog", "lf_test_demo", "dev")
    pipeline.create_schema(spark, settings)
    pipeline.build_bronze(spark, settings, bronze_observations(INGESTED_AT))
    pipeline.build_silver(spark, settings)
    pipeline.build_gold(spark, settings, SQL_DIR)
    return settings


@pytest.fixture
def scratch(spark):
    """An empty schema for tests that inject bad data."""
    settings = Settings("spark_catalog", "lf_test_scratch", "dev")
    spark.sql(f"DROP SCHEMA IF EXISTS {settings.namespace} CASCADE")
    pipeline.create_schema(spark, settings)
    return settings
