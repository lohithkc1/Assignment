"""Tests. Run with:  pytest -q

Unit tests use tiny in-memory frames. The scenario tests run the real pipeline
on the supplied files and pin the behaviours that matter most; they are
skipped if the data has not been placed in data/.
"""
from pathlib import Path

import pandas as pd
import pytest

from pipeline.common import parse_delivery_period
from pipeline.sources import bluepeak
from run_pipeline import run

DATA = Path(__file__).resolve().parents[1] / "data"
needs_data = pytest.mark.skipif(not (DATA / "sources" / "AsterTrade_contracts_20260915.csv").exists(),
                                reason="supplied data files not present in data/")


# ------------------------------------------------------------------ unit tests
@pytest.mark.parametrize("text, start, end", [
    ("2026-10", "2026-10-01", "2026-10-31"),
    ("Q3-2026", "2026-07-01", "2026-09-30"),
    ("Sep-26", "2026-09-01", "2026-09-30"),
    ("2027-02", "2027-02-01", "2027-02-28"),
])
def test_delivery_period_formats(text, start, end):
    assert parse_delivery_period(text) == (pd.Timestamp(start), pd.Timestamp(end))


@pytest.mark.parametrize("text", ["2026-14", "", "soon", None])
def test_delivery_period_invalid_is_null_not_error(text):
    assert all(pd.isna(v) for v in parse_delivery_period(text))


def test_booked_on_prefers_day_first_but_falls_back():
    entered = pd.Timestamp("2026-07-25 12:00")
    assert bluepeak._parse_booked_on("19/04/2026", pd.Timestamp("2026-04-19")) == (pd.Timestamp("2026-04-19"), False)
    assert bluepeak._parse_booked_on("07/25/2026", entered) == (pd.Timestamp("2026-07-25"), True)   # only valid as M/D
    assert bluepeak._parse_booked_on("04/07/2026", pd.Timestamp("2026-07-04"))[0] == pd.Timestamp("2026-07-04")
    assert pd.isna(bluepeak._parse_booked_on("31/02/2026", entered)[0])


# -------------------------------------------------------------- scenario tests
@pytest.fixture(scope="module")
def full():
    return run(DATA, Path("unused"), write=False)


@pytest.fixture(scope="module")
def day1():
    return run(DATA, Path("unused"), as_of="2026-09-15", write=False)


def row(tables, key, line=1):
    cur = tables["contract_line_current"]
    hit = cur[(cur["contract_key"] == key) & (cur["line_no"] == line)]
    assert len(hit) == 1, f"{key} line {line}: expected exactly one current row, got {len(hit)}"
    return hit.iloc[0]


@needs_data
def test_current_table_has_one_row_per_contract_line(full):
    assert not full["contract_line_current"].duplicated(["contract_key", "line_no"]).any()


@needs_data
def test_rerun_is_idempotent(full):
    again = run(DATA, Path("unused"), write=False)
    pd.testing.assert_frame_equal(full["contract_line_history"], again["contract_line_history"])


@needs_data
def test_late_arriving_older_revision_does_not_replace_current(day1, full):
    # AsterTrade 100014: rev 1 and 3 arrive on day 1, rev 2 arrives on day 2
    assert row(day1, "AsterTrade:100014")["version_no"] == 3
    assert "VERSION_GAP" in row(day1, "AsterTrade:100014")["dq_flags"]
    after = row(full, "AsterTrade:100014")
    assert after["version_no"] == 3 and after["quantity"] == 8150 and "VERSION_GAP" not in after["dq_flags"]


@needs_data
def test_reordered_columns_and_new_column_are_handled(full):
    # day-2 AsterTrade file swaps side/trade_date and adds broker_code
    r = row(full, "AsterTrade:100151")
    assert r["side"] == "BUY" and r["trade_date"] == pd.Timestamp("2026-09-15")
    assert any("broker_code" in d["columns_added"] for d in full["report"]["schema_drift"])


@needs_data
def test_snapshot_source_detects_changes_and_deletes(full):
    changed = row(full, "BluePeak:100114")
    assert changed["version_no"] == 2 and changed["quantity"] == 33300
    deleted = row(full, "BluePeak:100216")           # in the day-1 snapshot, gone on day 2
    assert deleted["is_deleted_in_source"] and not deleted["is_analytics_ready"]
    unchanged = row(full, "BluePeak:100101")
    assert unchanged["version_no"] == 1


@needs_data
def test_status_event_carries_lines_forward(full):
    # CinderFlow CF-26-0030: seq 3 (AMEND) has two lines, seq 4 (STATUS) has none of its own
    cur = full["contract_line_current"].query("contract_key == 'CinderFlow:CF-26-0030'")
    assert set(cur["version_no"]) == {4} and len(cur) == 2 and set(cur["status"]) == {"COMPLETED"}


@needs_data
def test_bushels_and_cents_per_pound_convert_to_metric_tonnes(full):
    corn = row(full, "BluePeak:100102")               # 990,000 BU corn at 4.9434 USD/BU
    assert corn["quantity_mt"] == pytest.approx(990000 * 0.0254012, abs=0.01)
    assert corn["price_per_mt"] == pytest.approx(4.9434 / 0.0254012, abs=0.01)
    sugar = row(full, "BluePeak:100122")              # USc/LB -> USD/MT
    assert 300 < sugar["price_per_mt"] < 700 and sugar["currency"] == "USD"


@needs_data
def test_unmapped_and_unconvertible_rows_are_kept_but_not_analytics_ready(full):
    cur = full["contract_line_current"]
    bad = cur[cur["dq_flags"].str.contains("UNMAPPED_COMMODITY|UOM_NOT_CONVERTIBLE|MISSING_QUANTITY")]
    assert len(bad) > 0 and not bad["is_analytics_ready"].any()


@needs_data
def test_implausible_measures_and_dates_are_flagged(full):
    huge = row(full, "AsterTrade:100023")             # 4,500,000 MT of wheat on one contract
    assert "QUANTITY_OUTLIER" in huge["dq_flags"] and not huge["is_analytics_ready"]
    tiny = row(full, "BluePeak:100218")               # 5 bushels
    assert "QUANTITY_OUTLIER" in tiny["dq_flags"]
    pricey = row(full, "CinderFlow:CF-26-0119")       # wheat at 28,648 USD/MT
    assert "PRICE_OUTLIER" in pricey["dq_flags"] and not pricey["is_analytics_ready"]
    future = row(full, "AsterTrade:100086")           # trade date in 2062, entered in 2026
    assert "IMPLAUSIBLE_TRADE_DATE" in future["dq_flags"]


@needs_data
def test_migrated_contract_is_not_counted_twice(full):
    old, new = row(full, "AsterTrade:100055"), row(full, "BluePeak:100105")
    assert old["superseded_by"] == "BluePeak:100105" and not old["is_analytics_ready"]
    assert new["is_analytics_ready"]
    assert old["quantity_mt"] == pytest.approx(new["quantity_mt"], rel=0.001)   # same deal, different units


@needs_data
def test_orphan_line_is_quarantined_not_loaded(full):
    q = full["quarantine"]
    assert (q["reason"] == "ORPHAN_LINE_NO_HEADER").sum() == 1
    assert "CinderFlow:CF-26-0152" not in set(full["contract_line_current"]["contract_key"])


@needs_data
def test_every_landed_row_is_accounted_for(full):
    # reconciliation: each contract id delivered appears in history or quarantine
    hist = set(full["contract_line_history"]["contract_key"])
    aster = pd.read_csv(DATA / "sources" / "AsterTrade_contracts_20260915.csv", dtype=str)
    assert {f"AsterTrade:{c}" for c in aster["contract_id"]} <= hist
