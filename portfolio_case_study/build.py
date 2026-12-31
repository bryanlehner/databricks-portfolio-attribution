# ruff: noqa: E501
"""Write the bryanlehner.com case study as project.json (the site's own fields) and preview.html."""

import html
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent

PROJECT = {
    "slug": "databricks-portfolio-attribution",
    "caseStudyType": "product_design",
    "title": "Databricks Portfolio Attribution",
    "subtitle": "Why did a trading desk fall behind its benchmark, and can you trust the answer?",
    "summary": "A trading desk finishes the year $19,380 behind the benchmark it is measured against. "
    "This project finds out why, proves the answer to the cent, and lets anyone ask about it in plain "
    "English. I built it on Databricks with simulated data, then scaled it to 30 million rows to see "
    "what would break.",
    "role": "Data & AI Engineer",
    "team": "Solo",
    "tools": [
        "Databricks",
        "Apache Spark",
        "PySpark",
        "Spark SQL",
        "Delta Lake",
        "Unity Catalog",
        "Lakeflow",
        "AI/BI Dashboards",
        "Genie",
        "Python",
    ],
    "heroImage": "00-live-page.png",
    "liveUrl": "https://databricks.lehnerdigital.net",
    "published": False,
}

SECTIONS = [
    (
        "context",
        "The Question",
        None,
        """
Fund managers are judged against a benchmark, usually a market index. When they fall behind, someone asks two questions: **why, and are you sure?**

The second one is harder. The answer is built from many daily figures. One missing or wrong row can change it, and the report will still look finished.

This project answers both for a fictional trading desk that starts 2025 with $1 million. All of its data is simulated, so everything can be shown publicly.
""",
    ),
    (
        "context",
        "Why a Fund Would Care",
        None,
        """
**Investors ask why.** After a bad month, a fund has to explain what drove the loss. A wrong answer costs trust.

**Big bets can hide behind good results.** This desk was ahead through November while holding 30% in semiconductors. Breaking results down by sector shows how much depends on one sector, though it can't predict a loss.

**Everyone needs the same number.** Portfolio managers, risk teams and investor relations often work from separate reports. Here, they would share one set of checked figures.

**What a real fund would need next:** individual holdings, short positions, borrowing and trading costs. Many hedge funds don't follow a benchmark, so they would also want results by strategy or trader. The approach to checking data would carry over, but the calculations would need extending.
""",
    ),
    (
        "solution",
        "What Databricks Is, and Why It Matters Here",
        None,
        """
**Databricks is a cloud platform for storing, processing and analyzing large amounts of data.** It is built around Apache Spark, which splits big jobs across many machines.

Many teams load data in one tool, calculate in another and report in a third. Each handoff is a chance for two people to end up with different numbers.

**Databricks can keep all of it in one place.** Here, the raw data, the calculations, the quality checks, the dashboard and the AI assistant all work from the same set of tables. When the dashboard and the assistant give a figure, it comes from data that has already been checked.
""",
    ),
    (
        "problem",
        "The Challenge",
        None,
        """
**Explain the gap exactly.** Adding up each day's percentage difference gives 1.83%. The real gap is 1.94%, because returns compound. An explanation that doesn't add up isn't one.

**Handle bad data in the open.** Rows arrive late, twice or wrong. Quietly fixing them hides the problem.

**Keep the AI honest.** An assistant that sounds confident and is slightly wrong is worse than none.
""",
    ),
    (
        "role",
        "My Role",
        None,
        """
I designed and built the whole project: the data pipeline, the calculations, the quality checks, the dashboard, the AI assistant's setup and tests, and the public demo. I used Claude Code as an AI coding assistant.
""",
    ),
    (
        "feature_image",
        "The Answer: One Bad Month",
        "01-lead-turned-into-shortfall.png",
        """
At the end of November the desk was $17,362 ahead. By December 31 it was $19,380 behind.
""",
    ),
    (
        "solution",
        "The Cause: One Big Bet",
        "02-sectors.png",
        """
The desk held 30% in semiconductors, against the benchmark's 20%. That helped for most of the year, then hurt when they sold off in December. Semiconductors were the largest single cause, at $10,861 for the full year.

I measured each sector in dollars, using what each account was worth that morning. That way, the sectors add up to the gap to the cent.
""",
    ),
    (
        "solution",
        "A Pipeline That Has to Prove Its Numbers",
        "03-pipeline-checks.png",
        """
Data moves through three stages. **Bronze** keeps every row as it arrived. **Silver** keeps only clean rows, and rejected ones are set aside with a reason. **Gold** holds the final results.

Gold is calculated twice, once in SQL and once in separate Python code. If the two differ by a cent or more, the run fails.
""",
    ),
    (
        "solution",
        "When a Row Is Late, It Waits",
        "04-late-row.png",
        """
I built a second version that loads only new files, then sent it a missing row and a wrong number. It published through December 8, held the 9th and gave the reason. Later days waited, because each day's value builds on the one before.

Once the missing row and the correction arrived, it caught up and matched a full rebuild to the cent.
""",
    ),
    (
        "solution",
        "At 30 Million Rows, My Own Check Crashed",
        "05-check-crashed.png",
        """
The demo has 1,500 rows. I ran the same calculations for 20,000 simulated portfolios, or 30 million rows. Spark was fine. The Python check I had added for safety crashed, most likely because it ran out of memory.

Now SQL checks every portfolio, and Python fully recalculates a sample of 100. The cost is that an error outside the sample, if it still adds up, could be missed.
""",
    ),
    (
        "feature_image",
        "Fixing a Mistake, Six Times Faster",
        "07-six-times-faster.png",
        """
The first design rebuilt everything to correct a single number. The new one rebuilds only the portfolios affected.
""",
    ),
    (
        "testing",
        "An AI Assistant, Tested Like Code",
        "06-genie.png",
        """
Genie, the Databricks assistant, turns a plain-English question into a database query. In the first round its query was right, but it wrote 13.99% when the answer rounds to 14.00%.

So I test it against known answers: **14 questions, three times each**. All 14 passed in the last run. Some are traps, such as asking how the desk's Nvidia position did. The data has no individual stocks, so the right answer is to say so.
""",
    ),
    (
        "results",
        "Results",
        None,
        """
**The gap is explained to the cent:** $19,379.59, split across six sectors.

**The check that crashed now takes 5.9 seconds** at 30 million rows.

**Correcting 99 portfolios takes 10.2 seconds, down from 63.5.**

**All 14 assistant questions passed**, three times each.
""",
    ),
    (
        "learnings",
        "Learnings",
        None,
        """
**Load-test the safeguards, not just the pipeline.** The part I added to prove the numbers was the first to break.

**Report what didn't help.** Reorganizing the tables made lookups no faster, and storing each row once cut build time by only about 9%. I kept both results in the write-up.

**A right query can still produce a wrong sentence.** Test the words an AI writes, not only its math.

**Still to build:** alerts when a day is held, a production setup, and access rules for each team.
""",
    ),
]


def rich(text):
    escaped = html.escape(text.strip(), quote=False)
    bold = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", escaped)
    return "".join(f"<p>{p}</p>" for p in bold.split("\n\n"))


def main():
    sections = [
        {
            "sectionType": kind,
            "title": title,
            "content": text.strip(),
            "image": image,
            "sortOrder": n,
        }
        for n, (kind, title, image, text) in enumerate(SECTIONS)
    ]
    for section in sections:
        if section["image"]:
            assert (HERE / "images" / section["image"]).exists(), section["image"]
        # The site shows ** literally in this section type.
        assert section["sectionType"] != "feature_image" or "**" not in section["content"]
    payload = {"project": PROJECT, "sections": sections}
    text = json.dumps(payload, indent=2, ensure_ascii=False)
    (HERE / "project.json").write_text(text + "\n", encoding="utf-8")
    body = "".join(
        f"<section><h2>{html.escape(s['title'])}</h2>{rich(s['content'])}"
        + (f'<img src="images/{s["image"]}" alt="{html.escape(s["title"])}">' if s["image"] else "")
        + "</section>"
        for s in sections
    )
    tools = "".join(f"<li>{t}</li>" for t in PROJECT["tools"])
    page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Databricks case study preview</title>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;600;700&display=swap">
<style>*{{box-sizing:border-box}}body{{margin:0;background:#fff;color:#0f172a;font:18px/1.65 "DM Sans",Arial,sans-serif}}
main{{max-width:800px;margin:auto;padding:40px 16px 80px}}h1{{font-size:clamp(36px,7vw,60px);line-height:1.05;letter-spacing:-.03em;margin:8px 0 18px}}
.sub{{font-size:22px;line-height:1.4;color:#64748b;margin:0 0 20px}}.role,.team{{color:#64748b;font-size:16px;margin:0}}
ul{{display:flex;flex-wrap:wrap;gap:8px;list-style:none;padding:0;margin:20px 0 32px}}li{{border:1px solid #e2e8f0;border-radius:6px;padding:4px 12px;font-size:14px}}
img{{display:block;width:100%;height:auto;border:1px solid #e2e8f0;border-radius:8px;margin-top:20px}}h2{{font-size:28px;line-height:1.2;letter-spacing:-.02em;margin:0 0 12px}}
section{{border-top:1px solid #e2e8f0;padding:40px 0}}p{{margin:0 0 14px}}a{{color:#1d4ed8}}</style></head><body><main>
<p class="role">{PROJECT["role"]}</p><h1>{PROJECT["title"]}</h1><p class="sub">{PROJECT["subtitle"]}</p>
<p class="team">{PROJECT["team"]} · <a href="{PROJECT["liveUrl"]}">See the live demo</a></p><ul>{tools}</ul>
<img src="images/{PROJECT["heroImage"]}" alt="The live Databricks demo page" style="margin-bottom:32px">
<section><h2>Overview</h2><p>{PROJECT["summary"]}</p></section>{body}</main></body></html>"""
    (HERE / "preview.html").write_text(page, encoding="utf-8")
    words = sum(len(s["content"].split()) for s in sections)
    print(f"{len(sections)} sections, {words} words")


if __name__ == "__main__":
    main()
