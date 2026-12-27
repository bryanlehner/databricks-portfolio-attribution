"""Demo constants and environment settings. No Spark import, no hard-coded catalog."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass

OPENING_CAPITAL = 1_000_000.0
SIMULATION_YEAR = 2025
SIMULATION_SEED = 42
SOURCE_NAME = "SIMULATED"

# Largest acceptable difference, in dollars, between attribution and the real gap.
RECONCILIATION_TOLERANCE_USD = 0.01
WEIGHT_SUM_TOLERANCE = 1e-6

_IDENTIFIER = re.compile(r"[A-Za-z0-9_-]+")


@dataclass(frozen=True)
class Settings:
    """Where the demo's tables live."""

    catalog: str
    schema: str
    environment: str = "dev"
    data_label: str = "SIMULATED DATA"  # shown on every table and view
    key: str = ""  # column that separates portfolios, when a table holds more than one
    prefix: str = ""  # added to table names, so two designs can share a schema

    def __post_init__(self) -> None:
        if "'" in self.data_label:
            raise ValueError("data_label cannot contain a quote")
        # These values are interpolated into SQL, so reject anything unusual.
        for name in ("catalog", "schema", "environment"):
            value = getattr(self, name)
            if not _IDENTIFIER.fullmatch(value):
                raise ValueError(f"Invalid {name}: {value!r}")
        for name in ("key", "prefix"):
            value = getattr(self, name)
            if value and not _IDENTIFIER.fullmatch(value):
                raise ValueError(f"Invalid {name}: {value!r}")

    @property
    def namespace(self) -> str:
        return f"`{self.catalog}`.`{self.schema}`"

    def table(self, name: str) -> str:
        return f"{self.namespace}.`{self.prefix}{name}`"


def default_schema(user: str, environment: str) -> str:
    """Per-user schema in dev, one shared schema in any other environment."""
    if environment == "dev":
        return f"lf_demo_{hashlib.sha256(user.encode()).hexdigest()[:8]}"
    return f"lehner_finance_{environment}"


def notebook_settings(spark, dbutils) -> Settings:
    """Read the catalog / schema / environment widgets, filling in blanks.

    Lakeflow Job parameters with the same names override the widget defaults.
    """
    for name, default in (("catalog", ""), ("schema", ""), ("environment", "dev")):
        dbutils.widgets.text(name, default)
    catalog, schema, environment = (
        dbutils.widgets.get(name).strip() for name in ("catalog", "schema", "environment")
    )
    row = spark.sql("SELECT current_catalog() AS catalog, current_user() AS user").first()
    environment = environment or "dev"
    return Settings(
        catalog=catalog or row["catalog"],
        schema=schema or default_schema(row["user"], environment),
        environment=environment,
    )
