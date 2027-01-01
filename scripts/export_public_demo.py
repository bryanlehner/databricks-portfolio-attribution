"""Export the simulated dashboard results for the public page, and write public_demo/data.json.

Read-only: runs SELECTs through the Databricks CLI. Set DATABRICKS_CONFIG_PROFILE first.
"""

import argparse
import json
import shutil
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

QUERIES = {
    "daily": """SELECT session_day, portfolio_daily_return, benchmark_daily_return,
        active_daily_return,
        desk_open_value, benchmark_open_value, desk_value, benchmark_value, performance_gap,
        desk_drawdown, benchmark_drawdown FROM daily_performance ORDER BY session_day""",
    "sectors": """SELECT session_day, sector, desk_pnl, benchmark_pnl, active_pnl
        FROM daily_sector_attribution ORDER BY session_day, sector""",
    "weights": """SELECT sector, desk_w, bench_w FROM portfolio_gold
        WHERE session_day = (SELECT max(session_day) FROM portfolio_gold) ORDER BY sector""",
    "quality": """SELECT raw_rows, accepted_rows, duplicate_rows,
        null_key_rows + null_return_rows AS null_rows
        FROM data_quality_summary""",
    "checks": """SELECT layer, check_name, passed, failures, detail,
        date_format(checked_at, 'yyyy-MM-dd') AS checked_on
        FROM data_quality_checks ORDER BY layer DESC, check_name""",
    "quarantine": """SELECT reject_reason, session_day, sector, ret FROM portfolio_quarantine
        ORDER BY session_day, sector""",
    "summary": "SELECT * FROM portfolio_summary",
}


def run(name, sql, options):
    """Return one query's rows as {"columns": [...], "rows": [...]}."""
    body = {
        "statement": sql,
        "warehouse_id": options.warehouse,
        "catalog": options.catalog,
        "schema": options.schema,
        "wait_timeout": "50s",
        "on_wait_timeout": "CANCEL",
    }
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder, "body.json")
        path.write_text(json.dumps(body), encoding="utf-8")
        done = subprocess.run(
            [
                shutil.which("databricks") or "databricks",
                "api",
                "post",
                "/api/2.0/sql/statements",
                "--json",
                f"@{path}",
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
    if done.returncode:
        raise RuntimeError(f"{name}: {done.stderr.strip()}")
    reply = json.loads(done.stdout)
    if reply["status"]["state"] != "SUCCEEDED" or reply["result"].get("next_chunk_index"):
        raise RuntimeError(f"{name}: {reply['status']}")
    return {
        "columns": [c["name"] for c in reply["manifest"]["schema"]["columns"]],
        "rows": reply["result"].get("data_array", []),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("--catalog", "--schema", "--warehouse"):
        parser.add_argument(flag, required=True)
    options = parser.parse_args()
    with ThreadPoolExecutor(4) as pool:
        jobs = {name: pool.submit(run, name, sql, options) for name, sql in QUERIES.items()}
        data = {name: job.result() for name, job in jobs.items()}
    data["exported"] = date.today().isoformat()
    out = Path(__file__).resolve().parents[1] / "public_demo" / "data.json"
    out.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
    print({name: len(data[name]["rows"]) for name in QUERIES}, out.stat().st_size)


if __name__ == "__main__":
    main()
