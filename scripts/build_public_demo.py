"""Build the static public page in public_demo/site from data.json and docs/genie_tests.md."""

import json
import re
import shutil
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PAGE = ROOT / "public_demo"
SITE = PAGE / "site"


def records(table):
    return [dict(zip(table["columns"], row, strict=True)) for row in table["rows"]]


def long_date(text):
    day = date.fromisoformat(text)
    return f"{day:%B} {day.day}, {day.year}"


def genie_answers(markdown):
    """Read each recorded question, answer and query from the Genie test report."""
    found = []
    for part in markdown.split("\n## ")[1:]:
        question, body = part.split("\n", 1)
        sql = re.search(r"```sql\n(.*?)\n```", body, re.S)
        quoted = [line[1:].strip() for line in body.splitlines() if line.startswith(">")]
        found.append(
            {
                "q": question.strip(),
                "r": re.search(r"\*\*Result:\*\* PASS \((.+?)\)", body).group(1),
                "e": re.search(r"\*\*Expected:\*\* (.+)", body).group(1),
                "a": "\n".join(quoted),
                "sql": sql.group(1)
                .replace("<catalog>.<schema>.", "")
                .replace("`<catalog>`.`<schema>`.", "")
                if sql
                else "",
            }
        )
    return found


def main():
    data = json.loads((PAGE / "data.json").read_text(encoding="utf-8"))
    weights = [
        [r["sector"], float(r["desk_w"]), float(r["bench_w"])] for r in records(data["weights"])
    ]
    names = [row[0] for row in weights]
    pnl = {(r["session_day"], r["sector"]): r for r in records(data["sectors"])}
    days = []
    for r in records(data["daily"]):
        day = r["session_day"]
        days.append(
            [day]
            + [round(float(r[c]), 10) for c in ("portfolio_daily_return", "benchmark_daily_return")]
            + [
                round(float(r[c]), 4)
                for c in (
                    "desk_open_value",
                    "benchmark_open_value",
                    "desk_value",
                    "benchmark_value",
                )
            ]
            + [round(float(r[c]), 8) for c in ("desk_drawdown", "benchmark_drawdown")]
            + [
                [round(float(pnl[day, n][c]), 4) for n in names]
                for c in ("desk_pnl", "benchmark_pnl")
            ]
        )
    checks = records(data["checks"])
    report = (ROOT / "docs" / "genie_tests.md").read_text(encoding="utf-8")
    payload = {
        "sectors": names,
        "days": days,
        "weights": weights,
        "quality": data["quality"]["rows"][0],
        "checks": [[c["layer"], c["check_name"], c["passed"] == "true"] for c in checks],
        "quarantine": data["quarantine"]["rows"],
        "genie": genie_answers(report),
    }
    text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).replace("<", "\\u003c")
    exported = data["exported"]
    html = (PAGE / "page.html").read_text(encoding="utf-8")
    html = html.replace("__EXPORTED__", long_date(exported))
    html = html.replace(
        "__TESTED__", long_date(re.search(r"on (\d{4}-\d\d-\d\d)", report).group(1))
    )
    html = html.replace("__DATA__", text)
    SITE.mkdir(parents=True, exist_ok=True)
    (SITE / "index.html").write_text(html, encoding="utf-8", newline="\n")
    shutil.copyfile(ROOT / "case_study" / "index.html", SITE / "case-study.html")
    print(f"{len(html):,} characters, {len(days)} days, {len(payload['genie'])} questions")


if __name__ == "__main__":
    main()
