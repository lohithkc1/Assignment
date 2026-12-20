"""CinderFlow adapter.

Delivery pattern : EVENT LOG in two files.
                     headers - one row per deal event (NEW / AMEND / STATUS / CANCEL)
                     lines   - the deal's lines as of that event; only NEW and
                               AMEND events carry lines
                   Day 1 is the full log, day 2 a delta that can contain late
                   events and re-sent ones.
Version          : `event_seq`. The state of a deal at event N is the header
                   of event N plus the lines of the latest line-bearing event
                   <= N (a STATUS or CANCEL event does not repeat the lines).
Grain            : one row per deal line - a deal can have several lines with
                   different prices and delivery windows.
"""
from __future__ import annotations

import pandas as pd

from ..common import LINEAGE_COLUMNS, add_flag, clean_code, clean_text, finalise, to_date, to_number, to_utc

SYSTEM = "CinderFlow"
DATASETS = {
    "deal_headers": (
        r"CinderFlow_deal_headers_(\d{8})\.csv",
        ["event_id", "ticket", "event_seq", "event_type", "branch", "deal_type", "partner", "execution_time",
         "denomination", "state", "header_qty_total", "header_qty_unit", "freight_term", "audit_created",
         "audit_changed"],
    ),
    "deal_lines": (
        r"CinderFlow_deal_lines_(\d{8})\.csv",
        ["ticket", "event_seq", "line_no", "material", "line_qty", "qty_unit", "settlement_price", "laycan_from",
         "laycan_to", "route", "specification"],
    ),
}

SIDE_MAP = {"PURCHASE": "BUY", "BUY": "BUY", "SALE": "SELL", "SELL": "SELL"}
STATUS_MAP = {"ACTIVE": "ACTIVE", "COMPLETED": "COMPLETED", "CANCELLED": "CANCELLED"}
CURRENCY_MAP = {"RMB": "CNY"}   # ISO 4217 code for renminbi
# The governance table defines TON as a US short ton (0.907 MT). In CinderFlow the
# header total (in MT) equals the plain sum of line quantities for 37 of 38 deals
# with TON lines, and never matches the short-ton conversion - so this system
# evidently uses TON for a metric tonne. Rows are flagged UOM_INTERPRETED so the
# decision is visible and reversible; remove this entry to apply the governed factor.
UOM_MAP = {"TON": "MT"}


def _dedupe(raw: pd.DataFrame, key: list[str], order: list[str]):
    """Drop exact re-deliveries; for the same key with different content keep the last by `order`."""
    business_cols = [c for c in raw.columns if c not in LINEAGE_COLUMNS and not c.startswith("_")]
    df = raw.sort_values(["_extract_date", "_row_number"]).drop_duplicates(subset=business_cols, keep="first")
    df = df.sort_values(key + order)
    conflict = df.duplicated(key, keep=False)
    df = df.drop_duplicates(key, keep="last").copy()
    df["_conflict"] = conflict.reindex(df.index)
    return df


def to_canonical(bronze: dict[str, pd.DataFrame]):
    headers, lines = bronze["deal_headers"].copy(), bronze["deal_lines"].copy()
    for frame in (headers, lines):
        frame["ticket"] = frame["ticket"].str.strip()
        frame["_seq"] = to_number(frame["event_seq"])
    lines["_line_no"] = to_number(lines["line_no"])
    headers["_changed"] = to_utc(headers["audit_changed"])

    quarantine = [
        headers[headers["ticket"].eq("") | headers["_seq"].isna()].assign(reason="MISSING_KEY"),
        lines[lines["ticket"].eq("") | lines["_seq"].isna() | lines["_line_no"].isna()].assign(reason="MISSING_KEY"),
    ]
    headers = headers[~(headers["ticket"].eq("") | headers["_seq"].isna())]
    lines = lines[~(lines["ticket"].eq("") | lines["_seq"].isna() | lines["_line_no"].isna())]

    # headers: same (ticket, event_seq) twice -> latest audit_changed wins
    headers = _dedupe(headers, ["ticket", "_seq"], ["_changed", "event_id"])
    # lines have no timestamp or event id: the most recently delivered row wins
    lines = _dedupe(lines, ["ticket", "_seq", "_line_no"], ["_extract_date", "_row_number"])

    # lines whose header event never arrived cannot be attributed to a deal state
    header_keys = set(zip(headers["ticket"], headers["_seq"]))
    orphan = ~pd.Series(list(zip(lines["ticket"], lines["_seq"])), index=lines.index).isin(header_keys)
    quarantine.append(lines[orphan].assign(reason="ORPHAN_LINE_NO_HEADER"))
    lines = lines[~orphan]

    # each header event -> the latest line-bearing event at or before it
    line_events = lines[["ticket", "_seq"]].drop_duplicates().rename(columns={"_seq": "_lines_seq"})
    line_events["_lines_seq_key"] = line_events["_lines_seq"]
    headers = pd.merge_asof(headers.sort_values("_seq"), line_events.sort_values("_lines_seq_key"),
                            left_on="_seq", right_on="_lines_seq_key", by="ticket", direction="backward")
    quarantine.append(headers[headers["_lines_seq"].isna()].assign(reason="HEADER_WITHOUT_LINES"))
    headers = headers[headers["_lines_seq"].notna()]

    df = headers.merge(lines.drop(columns=["event_seq"]), left_on=["ticket", "_lines_seq"], right_on=["ticket", "_seq"],
                       suffixes=("", "_line"))

    out = pd.DataFrame(index=df.index)
    out["dq_flags"] = ""
    add_flag(out, df["_conflict"] | df["_conflict_line"], "DUPLICATE_KEY_CONFLICT")

    out["source_system"] = SYSTEM
    out["source_contract_id"] = df["ticket"]
    out["line_no"] = df["_line_no"]
    out["version_no"] = df["_seq"]
    out["version_ts"] = df["_changed"]
    out["created_ts"] = to_utc(df["audit_created"])

    out["company_code"] = clean_code(df["branch"])
    out["counterparty_code"] = clean_code(df["partner"])
    out["counterparty_name"] = None
    out["commodity_code"] = clean_code(df["material"])

    out["side"] = clean_code(df["deal_type"]).map(SIDE_MAP)

    # execution_time carries the branch's UTC offset; the trade date is the LOCAL business date
    local_date = pd.to_datetime(df["execution_time"].str.slice(0, 10), format="%Y-%m-%d", errors="coerce")
    out["trade_date"] = local_date.where(local_date.dt.year >= 2000)     # 1900-01-01 is a "not set" sentinel
    add_flag(out, out["trade_date"].isna(), "INVALID_TRADE_DATE")

    out["quantity"] = to_number(df["line_qty"])
    uom = clean_code(df["qty_unit"])
    out["quantity_uom"] = uom.map(UOM_MAP).fillna(uom)
    add_flag(out, uom.isin(list(UOM_MAP)), "UOM_INTERPRETED")
    out["price"] = to_number(df["settlement_price"])
    out["price_uom"] = "MT"       # ASSUMPTION: settlement_price is per metric tonne
    out["price_type"] = "FIXED"   # ASSUMPTION: flat-price deals
    ccy = clean_code(df["denomination"])
    out["currency"] = ccy.map(CURRENCY_MAP).fillna(ccy)

    out["delivery_start"] = to_date(df["laycan_from"], "%Y%m%d")
    out["delivery_end"] = to_date(df["laycan_to"], "%Y%m%d")
    add_flag(out, out["delivery_start"].isna() | out["delivery_end"].isna(), "INVALID_DELIVERY_PERIOD")

    out["incoterm"] = clean_code(df["freight_term"])
    route = df["route"].str.split(">", n=1, expand=True).reindex(columns=[0, 1])
    out["origin"] = clean_text(route[0])
    out["destination"] = clean_text(route[1])
    out["quality_spec"] = clean_text(df["specification"])

    out["status_src"] = clean_text(df["state"])
    out["status"] = clean_code(df["state"]).map(STATUS_MAP)
    out["is_deleted_in_source"] = False
    # header total of every event (also STATUS/CANCEL) should equal the sum of the deal's lines
    out["control_total_mt"] = to_number(df["header_qty_total"]).where(clean_code(df["header_qty_unit"]).eq("MT"))
    out["migrated_from"] = None

    out["source_file"] = df["_source_file"]          # lineage of the header event
    out["extract_date"] = df["_extract_date"]
    out["source_row_number"] = df["_row_number"]

    quarantine = pd.concat([q for q in quarantine if len(q)], ignore_index=True) if any(len(q) for q in quarantine) \
        else pd.DataFrame(columns=["reason"])
    quarantine["source_system"] = SYSTEM
    return finalise(out), quarantine
