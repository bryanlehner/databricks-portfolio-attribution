"""Rebuild the whole demo locally by running the real notebooks in order.

The notebooks are plain Python files, so the only stand-ins needed are the
`dbutils` widgets and `display` that Databricks normally provides.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from types import SimpleNamespace

import matplotlib

matplotlib.use("Agg")

from local_spark import create_session

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "docs" / "images" / "portfolio_review.png"
NOTEBOOKS = (
    "00_setup.py",
    "01_generate_bronze.py",
    "02_build_silver.py",
    "03_build_gold.py",
    "07_run_quality_checks.py",
    "04_portfolio_analysis.py",
)


class Widgets:
    def __init__(self, **values: str) -> None:
        self._values = values

    def text(self, name: str, default: str) -> None:
        self._values.setdefault(name, default)

    def get(self, name: str) -> str:
        return self._values[name]


def display(item) -> None:
    if hasattr(item, "savefig"):
        CHART.parent.mkdir(parents=True, exist_ok=True)
        item.savefig(CHART, dpi=130)
        print(f"Chart saved to {CHART.relative_to(ROOT)}")
    else:
        item.show(20, truncate=False)


def run_notebooks(spark, schema: str) -> None:
    dbutils = SimpleNamespace(widgets=Widgets(schema=schema))
    os.chdir(ROOT / "notebooks")  # Databricks also runs a notebook from its own folder
    for name in NOTEBOOKS:
        print(f"\n===== {name} =====")
        code = compile(Path(name).read_text(encoding="utf-8"), name, "exec")
        exec(code, {"spark": spark, "dbutils": dbutils, "display": display})


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lehner-finance-") as warehouse:
        session = create_session(warehouse)
        try:
            run_notebooks(session, schema="lf_demo_local")
        finally:
            session.stop()
