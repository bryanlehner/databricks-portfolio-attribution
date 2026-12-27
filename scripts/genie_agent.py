"""Create or update the Genie Agent, and test its answers against verified SQL.

    python scripts/genie_agent.py deploy --catalog <c> --schema <s> --warehouse <id> [--space <id>]
    python scripts/genie_agent.py test   --catalog <c> --schema <s> --warehouse <id> --space <id>

Uses the Databricks CLI and its saved login (set DATABRICKS_CONFIG_PROFILE to choose one).
`test` asks every question several times, because answers vary, and saves everything to
docs/genie_tests.md. It checks the query results and that key figures appear in the written
answer. Read the wording yourself before calling an answer good.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPACE = ROOT / "resources" / "genie" / "portfolio_analyst.json"
QUESTIONS = ROOT / "resources" / "genie" / "test_questions.json"
RESULTS = ROOT / "docs" / "genie_tests.md"
TITLE = "Lehner Finance Portfolio Analyst"
DESCRIPTION = (
    "Explains how a simulated trading desk performed against its benchmark in 2025, by day, "
    "month and sector. SIMULATED DATA: not a real fund and not investment advice."
)


def api(method: str, path: str, body: dict | None = None) -> dict:
    command = ["databricks", "api", method, path]
    if body is not None:
        command += ["--json", json.dumps(body)]
    tries = 4 if method == "get" else 1  # only reads are safe to repeat
    for attempt in range(1, tries + 1):
        done = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")
        if done.returncode == 0:
            return json.loads(done.stdout or "{}")
        if attempt < tries:
            time.sleep(3 * attempt)
    raise RuntimeError(done.stderr.strip())


def deploy(args) -> None:
    text = SPACE.read_text(encoding="utf-8")
    text = text.replace("{catalog}", args.catalog).replace("{schema}", args.schema)
    body = {
        "title": TITLE,
        "description": DESCRIPTION,
        "warehouse_id": args.warehouse,
        "serialized_space": json.dumps(json.loads(text)),
    }
    if args.space:
        reply = api("patch", f"/api/2.0/genie/spaces/{args.space}", body)
    else:
        if args.folder:
            body["parent_path"] = args.folder
        reply = api("post", "/api/2.0/genie/spaces", body)
    print("space_id:", reply["space_id"])


def run_sql(args, statement: str) -> list[list]:
    reply = api(
        "post",
        "/api/2.0/sql/statements",
        {
            "warehouse_id": args.warehouse,
            "catalog": args.catalog,
            "schema": args.schema,
            "statement": statement,
            "wait_timeout": "50s",
        },
    )
    if reply["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(json.dumps(reply["status"]))
    return reply["result"].get("data_array", [])


def ask(space: str, question: str) -> dict:
    base = f"/api/2.0/genie/spaces/{space}"
    started = api("post", f"{base}/start-conversation", {"content": question})
    path = f"{base}/conversations/{started['conversation_id']}/messages/{started['message_id']}"
    deadline = time.time() + 300
    while True:
        message = api("get", path)
        if message["status"] in ("COMPLETED", "FAILED", "CANCELLED") or time.time() > deadline:
            break
        time.sleep(4)
    answer = {"status": message["status"], "text": [], "sql": [], "rows": []}
    if message.get("error"):
        answer["error"] = message["error"]
    for part in message.get("attachments") or []:
        if "text" in part:
            answer["text"].append(part["text"].get("content", ""))
        if "query" in part:
            answer["sql"].append(part["query"].get("query", ""))
            result = api("get", f"{path}/attachments/{part['attachment_id']}/query-result")
            data = result["statement_response"].get("result") or {}
            answer["rows"] += data.get("data_array") or []
    return answer


def same(expected: str, actual) -> bool:
    """Equal text, or equal numbers allowing for rounding and fraction-versus-percent."""
    if actual is None:
        return False
    actual = str(actual)
    try:
        want, got = float(expected), float(actual.replace(",", "").strip("$%"))
    except ValueError:
        return actual[:10] == expected[:10] if expected[:2] == "20" else actual == expected
    decimals = len(actual.split(".")[1]) if "." in actual and "E" not in actual else 0
    rounding = 0.5 * 10**-decimals + 1e-9
    return any(
        abs(got - want * scale) <= rounding and (abs(got) > rounding or abs(want) < 1e-9)
        for scale in (1, 100)
    )


def missing_rows(expected: list[list], actual: list[list]) -> list[list]:
    """Expected rows with no returned row that contains all of their values."""
    return [
        row
        for row in expected
        if not any(all(any(same(v, cell) for cell in got) for v in row) for got in actual)
    ]


def test(args) -> None:
    cases = json.loads(QUESTIONS.read_text(encoding="utf-8"))

    def check(case: dict) -> dict:
        result = {"question": case["question"], "expect": case["expect"]}
        result |= ask(args.space, case["question"])
        if "sql" in case:
            result["expected_rows"] = run_sql(args, case["sql"])
            missing = missing_rows(result["expected_rows"], result["rows"])
            ordered = not case.get("ordered") or (
                len(result["rows"]) == len(result["expected_rows"])
                and all(
                    not missing_rows([want], [got])
                    for want, got in zip(result["expected_rows"], result["rows"], strict=True)
                )
            )
            result["numbers"] = "match" if not missing and ordered else "MISMATCH"
        else:
            result["numbers"] = "none expected" if not result["rows"] else "REVIEW: returned data"
        text = " ".join(result["text"])
        absent = [phrase for phrase in case.get("say", []) if phrase not in text]
        result["wording"] = f"MISSING {absent}" if absent else "ok"
        return result

    with ThreadPoolExecutor(5) as pool:  # Genie limits how many questions run at once
        results = list(pool.map(check, cases * args.runs))
    for r in results:
        print(f"{r['numbers']:24} {r['wording']:12} {r['question']}")
    RESULTS.write_text(report(args, cases, results), encoding="utf-8", newline="\n")
    if not all(passed(r) for r in results):
        raise SystemExit("Some answers failed")


def passed(result: dict) -> bool:
    return result["numbers"] in ("match", "none expected") and result["wording"] == "ok"


def report(args, cases: list[dict], results: list[dict]) -> str:
    """The test document: every question, how it was checked, and what the agent said."""
    lines = [
        "# Genie Agent test results",
        "",
        f"SIMULATED DATA. Written by `scripts/genie_agent.py test` on {date.today()}.",
        f"Each question was asked {args.runs} times, each in a new conversation. A pass needs the",
        "right query result and the right figures in the written answer. The agent is not given",
        "answers to these questions as examples.",
    ]
    for case in cases:
        runs = [r for r in results if r["question"] == case["question"]]
        good = sum(passed(r) for r in runs)
        shown = next((r for r in runs if not passed(r)), runs[0])
        logic = f"`{case['sql']}`" if "sql" in case else "No query: the agent should decline."
        answer = max(shown["text"], key=len, default="(no answer)").strip()
        lines += [
            "",
            f"## {case['question']}",
            "",
            f"- **Result:** {'PASS' if good == len(runs) else 'FAIL'} ({good} of {len(runs)})",
            f"- **Expected:** {case['expect']}",
            f"- **Checked against:** {logic}",
            "",
            *(f"> {line}".rstrip() for line in answer.splitlines()),
        ]
        if shown["sql"]:
            sql = "\n".join(shown["sql"])
            sql = sql.replace(args.schema, "<schema>").replace(args.catalog, "<catalog>")
            lines += ["", "```sql", sql, "```"]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("action", choices=("deploy", "test"))
    for name in ("catalog", "schema", "warehouse"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--space", help="existing agent to update or test")
    parser.add_argument("--folder", help="workspace folder for a new agent")
    parser.add_argument("--runs", type=int, default=3, help="times to ask each question")
    options = parser.parse_args()
    if options.action == "test" and not options.space:
        parser.error("test needs --space")
    {"deploy": deploy, "test": test}[options.action](options)
