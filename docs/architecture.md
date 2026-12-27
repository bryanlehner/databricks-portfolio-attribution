# Architecture

All data is simulated.

```text
simulation.py ─► portfolio_bronze          raw rows, defects kept
                     │
                     ├─► portfolio_quarantine    rejected rows + reason
                     ├─► data_quality_summary    row counts by outcome
                     ▼
                 portfolio_silver          one valid row per day and sector
                     │   critical checks: stop here on failure
                     ▼
                 portfolio_gold            weighted and active returns
                     ├─► daily_performance ─────────► monthly_performance (view)
                     ├─► daily_sector_attribution ──► monthly_sector_attribution (view)
                     ├─► sector_attribution
                     └─► portfolio_summary
                         critical checks: recompute in plain Python and compare
```

## Decisions

**Rejected rows are kept.** Each bad row goes to `portfolio_quarantine` with one reason, so raw rows
always equal accepted plus rejected.

**Incomplete days stop the pipeline.** If a real sector row is rejected, that day's weights no longer sum
to one and its return would be wrong. The check fails and names the day; nothing is filled in.
Results are saved to `data_quality_checks` before the run fails.

**Two implementations of the maths.** Spark SQL builds the tables. `attribution.py` and `metrics.py`
compute the same results in plain Python, and the Gold step fails if they differ by a cent or more.
This collects Silver to the driver, which is fine for 1,500 rows but not for millions. The [scale test](#scale-test)
shows the replacement.

**The main demo replaces its tables on each run.** That is simple and safe at 1,500 rows. The incremental pipeline
below shows how the same tables are kept up to date without rereading old files.

## Incremental pipeline

```text
daily files ─► Auto Loader ─► portfolio_bronze ─► AUTO CDC ─► portfolio_history    every version of every row
                                   └─► portfolio_quarantine        │
                                                                   ▼
                       trading_calendar ─────────────────────► day_status           published, held or waiting
                                                                   ▼
                                                             portfolio_silver ─► the same Gold SQL as the main demo
```

**Files are read once.** Auto Loader remembers what it has read. Stages 2 and 3 read 59 and 74 rows, not all 1,503.

**Corrections replace, but nothing is lost.** Each row has a revision number. AUTO CDC uses the highest one, whatever
order they arrive in, and keeps the earlier ones. A resent copy changes nothing.

**Doubtful days are held, not guessed.** A day is held if a row is missing, no file came, two different rows claim
the same revision, or its correction was rejected. Later days wait, since each day's opening value depends on the one
before. The main demo stops the whole run instead; here a late file is normal, so the good days still go out.

**Not everything is incremental.** Databricks chooses how to refresh each table. In stages 2 and 3 it updated only the
affected rows of Silver, `portfolio_gold` and daily attribution, and recalculated `day_status`, `daily_performance`
and the summary in full. Those hold running totals. They are also small: one row per day, or one row.

**A stuck day needs attention.** A held day stops publishing until it is fixed. `day_status` gives the reason, but
nothing sends an alert yet.

## Scale test

`scale.py` builds the same results for many simulated portfolios in two ways: the original design with a portfolio key
added, and an improved one. Both use the Gold SQL from `pipeline.py`. Every timed build passed the same checks.
Medians, in seconds; the 30 million row column is from three runs, the others from one:

| Step | Design | 150,000 rows | 1.5 million | 30 million |
|---|---|---|---|---|
| Silver | original | 14.7 | 13.5 | 39.0 |
| | improved | 8.5 | 9.9 | 33.9 |
| Gold | original | 16.1 | 15.9 | 24.5 |
| | improved | 12.9 | 9.7 | 24.2 |
| Check | original: Python, every row | 4.7 | 34.2 | crashed |
| | improved: SQL for all, Python for 100 portfolios | 5.4 | 5.2 | 5.9 |
| Correct 99 portfolios | improved | 10.7 | 9.4 | 10.2 |
| Look up one portfolio | both | 0.4 | 0.4 | 0.5 |

**The Python check was the bottleneck.** It pulls every row onto one machine. At 1.5 million rows it was already
the slowest step. At 30 million, in one attempt, Python crashed 18 minutes into the run, most likely out of memory.

**With enough memory, the full check does finish.** `scripts/run_scale_check.py` ran the same check on a DGX Spark, a
desktop machine with 128 GB of memory, using local Spark on 8 processor cores and no GPU. One run of each size:

| | 150,000 rows | 1.5 million | 30 million |
|---|---|---|---|
| Python, every row | 1.4 s | 8.3 s | 147.3 s |
| SQL for all, Python for 100 portfolios | 2.9 s | 3.0 s | 3.8 s |
| Peak memory of the Python process | 0.3 GB | 1.7 GB | 32.4 GB |

Every portfolio matched. Python's memory grew almost in step with the rows, which fits the out-of-memory explanation
but doesn't prove it. Spark needed up to 12.3 GB more. It is a different machine and Spark setup, so the times don't compare the two platforms.

Now SQL confirms, for every portfolio, that all its rows reached Gold and its attribution adds up to its gap. Python
recalculates 100 portfolios in full. The trade: a calculation error that affects only portfolios outside the sample, and still adds up, could be missed.

**Corrections no longer rebuild everything.** The original design rebuilds Silver and Gold, 63.5 seconds. The improved
one replaces only the corrected portfolios, 10.2 seconds. A test confirms this gives the same result as a full rebuild.
It works because portfolios don't depend on each other. A corrected market return would still affect all of them.

**Two changes helped less than expected.** Storing each row once, with Silver as a view, cut storage by 45%, but build
time by only about 9%. Clustering tables by portfolio didn't make lookups faster: 30 million rows is still small enough
to read in half a second. It might matter on much larger data, but this test doesn't show that.

**Limits of the test.** Serverless compute chooses its own size, so times vary between runs and small differences mean
little. All portfolios share one simulated market and one year. The improvements are in the scale test only; the main
demo keeps the simpler design, which suits 1,500 rows.

**A failure worth knowing about.** The first 30 million row run stopped at the Silver checks. The test data's
"duplicate" rows had been calculated twice, and adding decimals in a different order changed the last digit, so they
weren't exact copies. The fix was in the test data. The checks were right to stop.

## Why attribution reconciles

Each day, a sector's impact uses each book's own opening value:

```text
active_pnl = desk_open * desk_w * ret  -  benchmark_open * bench_w * ret
```

A book's daily P&L sums to its change in value. Adding up every day and sector therefore gives exactly the
final desk value minus the final benchmark value.

Summing the percentage `active_ret` does not give the gap, because it ignores compounding. One consequence
of the dollar method: once the two books differ in value, a sector held at equal weight still shows a
small impact.

## Not built yet

A production target, alerts, and the dashboard as part of the bundle. Metric views were left out: the Gold tables already hold each
metric, and compounded returns can't be re-added across dates.
