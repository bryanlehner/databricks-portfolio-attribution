from collections import Counter, defaultdict
from datetime import date

import pytest

from lehner_finance.quality import BUSINESS_COLUMNS
from lehner_finance.simulation import SECTORS, clean_observations, trading_days

EXPECTED_SECTORS = {
    "Semiconductors", "Software", "Banks", "Energy", "Healthcare", "Industrials",
}  # fmt: skip


def test_every_day_has_all_six_sectors():
    by_day = defaultdict(list)
    for row in clean_observations():
        by_day[row["session_day"]].append(row["sector"])
    assert all(len(s) == 6 and set(s) == EXPECTED_SECTORS for s in by_day.values())


def test_weights_sum_to_one():
    assert sum(s.desk_w for s in SECTORS) == pytest.approx(1.0)
    assert sum(s.bench_w for s in SECTORS) == pytest.approx(1.0)


def test_calendar_covers_2025_without_weekends_or_holidays():
    days = trading_days()
    assert (days[0], days[-1], len(days)) == (date(2025, 1, 2), date(2025, 12, 31), 250)
    assert all(d.weekday() < 5 for d in days)
    assert date(2025, 12, 25) not in days


def test_same_seed_reproduces_the_same_data():
    assert clean_observations(1) == clean_observations(1)
    assert clean_observations(1) != clean_observations(2)


def test_exactly_two_defects_are_planted(raw_rows):
    clean = clean_observations()
    assert len(raw_rows) == len(clean) + 2
    assert sum(r["ret"] is None for r in raw_rows) == 1
    copies = Counter(tuple(r[c] for c in BUSINESS_COLUMNS) for r in raw_rows)
    assert sorted(copies.values())[-2:] == [1, 2]


def test_december_shock_makes_semiconductors_the_worst_sector():
    december = defaultdict(float)
    for row in clean_observations():
        if row["session_day"].month == 12:
            december[row["sector"]] += row["ret"]
    assert min(december, key=december.get) == "Semiconductors"
