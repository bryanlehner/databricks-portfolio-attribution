"""The dashboard files must match the Gold tables and show figures that reconcile."""

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FOLDER = ROOT / "resources" / "dashboard"
LABELS = {"portfolio_intelligence": "SIMULATED DATA"}
for path in FOLDER.glob("*.lvdash.json"):  # any other dashboard is a private, local one
    LABELS.setdefault(path.name.removesuffix(".lvdash.json"), "BACKTESTED, HYPOTHETICAL")
SPECS = {
    name: json.loads((FOLDER / f"{name}.lvdash.json").read_text(encoding="utf-8"))
    for name in LABELS
}
DATASETS = {d["name"]: d for d in SPECS["portfolio_intelligence"]["datasets"]}
every_dashboard = pytest.mark.parametrize("dashboard", LABELS)


def dataset_sql(name, start="2025-01-01", end="2025-12-31", sectors=(), datasets=DATASETS):
    """The dataset's query with the dashboard filters filled in."""
    chosen = "array(" + ", ".join(f"'{s}'" for s in sectors) + ")" if sectors else "array()"
    return (
        "".join(datasets[name]["queryLines"])
        .replace(":date_range.min", f"'{start}'")
        .replace(":date_range.max", f"'{end}'")
        .replace(":sectors", chosen)
        .replace(":groups", chosen)
    )


@pytest.fixture
def run(spark, demo):
    spark.sql(f"USE {demo.namespace}")
    yield lambda name, **filters: spark.sql(dataset_sql(name, **filters))
    spark.sql("USE default")


def shown_fields(widget):
    encodings = widget["spec"]["encodings"].values()
    flat = [e for item in encodings for e in (item if isinstance(item, list) else [item])]
    return {e["fieldName"] for e in flat if "fieldName" in e}


@every_dashboard
def test_widgets_use_columns_that_exist(run, dashboard):
    spec = SPECS[dashboard]
    datasets = {d["name"]: d for d in spec["datasets"]}
    columns = {name: set(run(name, datasets=datasets).columns) for name in datasets}
    for widget in (item["widget"] for page in spec["pages"] for item in page["layout"]):
        queried = set()
        for query in widget.get("queries", []):
            fields = {f["name"] for f in query["query"].get("fields", [])}
            assert fields <= columns[query["query"]["datasetName"]], widget["name"]
            queried |= fields
        if queried:
            assert shown_fields(widget) == queried, widget["name"]


@every_dashboard
def test_every_page_says_what_the_data_is(dashboard):
    for page in SPECS[dashboard]["pages"]:
        if page["pageType"] == "PAGE_TYPE_CANVAS":
            text = "".join(page["layout"][0]["widget"]["multilineTextboxSpec"]["lines"])
            assert LABELS[dashboard] in text


@every_dashboard
def test_layout_fills_each_row(dashboard):
    for page in SPECS[dashboard]["pages"]:
        if page["pageType"] != "PAGE_TYPE_CANVAS":
            continue
        rows = {}
        for item in page["layout"]:
            rows.setdefault(item["position"]["y"], []).append(item["position"])
        expected_y = 0
        for y in sorted(rows):
            assert y == expected_y
            assert sum(p["width"] for p in rows[y]) == 12
            assert len({p["height"] for p in rows[y]}) == 1
            expected_y += rows[y][0]["height"]


def test_full_year_figures_match_gold(run, spark, demo):
    summary = spark.table(demo.table("portfolio_summary")).first()
    kpis = run("kpis").first()
    assert kpis["desk_return"] == pytest.approx(summary["desk_return"])
    assert kpis["benchmark_return"] == pytest.approx(summary["benchmark_return"])
    assert abs(kpis["dollar_gap"] - summary["performance_gap_dollars"]) < 0.01
    assert kpis["max_drawdown"] == pytest.approx(summary["max_desk_drawdown"])
    assert kpis["largest_drag"] == summary["largest_negative_contributor"]


@pytest.mark.parametrize("start,end", [("2025-01-01", "2025-12-31"), ("2025-12-01", "2025-12-31")])
def test_charts_add_up_to_the_dollar_gap(run, start, end):
    dates = {"start": start, "end": end}
    gap = run("kpis", **dates).first()["dollar_gap"]
    for name in ("sector_totals", "daily_active"):
        assert abs(sum(r["active_pnl"] for r in run(name, **dates).collect()) - gap) < 0.01
    books = run("sector_books", **dates).collect()
    signed = sum(r["pnl"] if r["book"] == "Desk" else -r["pnl"] for r in books)
    assert abs(signed - gap) < 0.01
    cumulative = run("cumulative_active", **dates).collect()
    latest = {r["sector_group"]: r["cumulative_active_pnl"] for r in cumulative}
    assert abs(sum(latest.values()) - gap) < 0.01


def test_sector_filter_and_empty_dates(run):
    rows = run("sector_totals", sectors=["Banks"]).collect()
    assert [r["sector"] for r in rows] == ["Banks"]
    for name in DATASETS:
        run(name, start="2030-01-01", end="2030-12-31").collect()
