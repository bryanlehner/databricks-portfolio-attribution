"""Run the scale test's full Python check on one machine, and report its time and peak memory.

    python scripts/run_scale_check.py <portfolios> <work-folder> [heap, e.g. 20g] [cores]

SIMULATED DATA. Builds the original design first (1,500 rows per portfolio), then runs the same
`check_in_python` that crashed on Databricks serverless at 20,000 portfolios. Large sizes need a
lot of memory: cap the process, for example with `systemd-run --user -p MemoryMax=64G`.
"""

import os
import resource
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from lehner_finance import pipeline, scale  # noqa: E402
from lehner_finance.config import Settings  # noqa: E402


def java_peak_gb() -> float:
    """Peak memory of the Spark process this script started (Linux only)."""
    for status in Path("/proc").glob("[0-9]*/status"):
        try:
            fields = dict(line.split(":\t", 1) for line in status.read_text().splitlines())
        except (OSError, ValueError):
            continue
        if fields["PPid"].strip() == str(os.getpid()) and fields["Name"].strip() == "java":
            return int(fields["VmHWM"].split()[0]) / 1024**2
    return float("nan")


def main() -> None:
    portfolios, work = int(sys.argv[1]), Path(sys.argv[2]).resolve()
    heap = sys.argv[3] if len(sys.argv) > 3 else "8g"
    cores = sys.argv[4] if len(sys.argv) > 4 else "8"
    java = Path(sys.prefix) / "java"  # put there by setup_local_env.sh
    if java.is_dir():
        os.environ["JAVA_HOME"] = str(java)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("lehner-finance-scale-check")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", str(work / "warehouse"))
        .config("spark.local.dir", str(work / "tmp"))
        .config("spark.driver.memory", heap)
        .config("spark.driver.maxResultSize", "0")  # the check collects every row on purpose
        .config("spark.sql.shuffle.partitions", str(int(cores) * 4))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    settings = Settings("spark_catalog", f"scale_{portfolios}", key=scale.KEY)
    pipeline.create_schema(spark, settings)
    start = time.perf_counter()
    scale.build_feed(spark, settings, portfolios)
    rows = spark.table(settings.table("portfolio_bronze")).count()
    print(
        f"{portfolios:,} portfolios, {rows:,} rows ({time.perf_counter() - start:.1f}s)", flush=True
    )
    clock = scale.Stopwatch()
    scale.build_original(spark, settings, clock)
    print([(step, round(seconds, 1)) for step, seconds in clock.steps], flush=True)
    with clock.time("sample check"):
        scale.check_in_sql(spark, settings)
        scale.check_in_python(spark, settings, scale.sample(portfolios))
    print(f"SQL for all, Python for 100: {clock.steps[-1][1]:.1f}s", flush=True)
    with clock.time("full check"):
        worst = scale.check_in_python(spark, settings)
    python_gb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024**2
    gap = (
        spark.table(settings.table("portfolio_summary"))
        .where(f"{scale.KEY} = 0")
        .first()["performance_gap_dollars"]
    )
    print(
        f"Python for all: {clock.steps[-1][1]:.1f}s, worst ${worst:.6f}, gap ${gap:,.2f}, "
        f"peak memory Python {python_gb:.1f} GB, Java {java_peak_gb():.1f} GB",
        flush=True,
    )
    spark.stop()


if __name__ == "__main__":
    main()
