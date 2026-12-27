# Databricks notebook source
# MAGIC %md
# MAGIC # Portfolio review
# MAGIC **SIMULATED DATA.** Why did the desk fall behind its benchmark?

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lehner_finance.config import notebook_settings

settings = notebook_settings(spark, dbutils)
print(settings.namespace)

# COMMAND ----------

daily = spark.table(settings.table("daily_performance")).orderBy("session_day").toPandas()
sectors = spark.table(settings.table("sector_attribution")).orderBy("active_pnl").toPandas()
summary = spark.table(settings.table("portfolio_summary")).first()

print(f"Period            {summary['start_date']} to {summary['end_date']} (SIMULATED DATA)")
print(f"Desk              ${summary['ending_desk_value']:,.2f} ({summary['desk_return']:+.2%})")
print(
    f"Benchmark         ${summary['ending_benchmark_value']:,.2f} "
    f"({summary['benchmark_return']:+.2%})"
)
print(f"Gap               {summary['performance_gap_dollars']:,.2f} USD")
print(f"Attribution total {sectors['active_pnl'].sum():,.2f} USD")
print(
    f"Difference        "
    f"{abs(sectors['active_pnl'].sum() - summary['performance_gap_dollars']):.6f} USD"
)
print(f"Max drawdown      {summary['max_desk_drawdown']:.2%}")
print(f"Largest drag      {summary['largest_negative_contributor']}")

# COMMAND ----------

import matplotlib.pyplot as plt
from matplotlib.dates import DateFormatter

NAVY, BLUE, GRAY, RED, INK = "#14284B", "#2A6FBB", "#8A94A3", "#C0392B", "#4A5568"


def dollars(value, _=None):
    return f"-${abs(value):,.0f}" if value < 0 else f"${value:,.0f}"


fig, (left, right) = plt.subplots(
    1, 2, figsize=(14, 5.6), width_ratios=[1.35, 1], facecolor="white"
)

for column, color, label in (
    ("benchmark_value", GRAY, "Benchmark"),
    ("desk_value", BLUE, "Desk"),
):
    left.plot(daily["session_day"], daily[column], color=color, linewidth=2, label=label)
left.set_title("Account value, $1,000,000 opening capital", loc="left", color=NAVY, fontsize=12)
left.xaxis.set_major_formatter(DateFormatter("%b"))
left.yaxis.set_major_formatter(dollars)
left.grid(axis="y", color="#E6E9EE", linewidth=0.8)
left.legend(frameon=False, labelcolor=INK, loc="lower left")

values = sectors["active_pnl"][::-1]
bars = right.barh(
    sectors["sector"][::-1], values, color=[RED if v < 0 else BLUE for v in values], height=0.6
)
right.bar_label(bars, labels=[dollars(v) for v in values], padding=5, color=INK, fontsize=10)
right.axvline(0, color=INK, linewidth=0.8)
right.margins(x=0.22)
right.set_xticks([])
right.set_title("Contribution to the gap by sector", loc="left", color=NAVY, fontsize=12)

for axis in (left, right):
    axis.set_axisbelow(True)
    axis.tick_params(colors=INK, length=0)
    axis.spines[:].set_visible(False)

fig.suptitle(
    f"LEHNER FINANCE  |  Desk finished {dollars(abs(summary['performance_gap_dollars']))} "
    f"{'behind' if summary['performance_gap_dollars'] < 0 else 'ahead of'} its benchmark",
    x=0.01, ha="left", color=NAVY, fontsize=15, fontweight="bold",
)  # fmt: skip
fig.text(0.01, 0.005, "SIMULATED DATA. Not a real portfolio.", color=INK, fontsize=9)
fig.tight_layout(rect=(0, 0.03, 1, 0.97))
display(fig)
