"""BluePeak adapter.

Delivery pattern : FULL SNAPSHOT of all trades every day, one row per trade,
                   no version number.
Version          : derived here by comparing consecutive snapshots:
                     - first time a trade is seen           -> version 1
                     - a business column changed            -> next version
                     - trade missing from a later snapshot  -> next version,
                       is_deleted_in_source = True (hard delete in the source)
Grain            : one line per trade.
"""
from __future__ import annotations

import re

import pandas as pd

from ..common import (LINEAGE_COLUMNS, add_flag, clean_code, clean_text, finalise, parse_delivery_period,
                      to_number, to_utc)

SYSTEM = "BluePeak"
DATASETS = {
    "trades": (
        r"BluePeak_trades_(\d{8})\.csv",
        ["trade_no", "legal_entity", "commodity_label", "customer_account", "customer_name", "buy_sell_flag",
         "booked_on", "volume", "volume_uom", "agreed_rate", "rate_unit", "currency_code", "delivery_period",
         "origin_country", "destination_country", "lifecycle", "entered_ts", "revised_ts", "pricing_basis",
         "broker_note"],
    )
}

SIDE_MAP = {"B": "BUY", "BUY": "BUY", "S": "SELL", "SELL": "SELL"}   # 'P' is NOT mapped: undocumented code
STATUS_MAP = {"LIVE": "ACTIVE", "CLOSED": "COMPLETED", "VOID": "CANCELLED"}
CURRENCY_MAP = {"US$": "USD"}
# rate_unit "<currency>/<unit>". 'USc' = US cents -> scale to dollars.
RATE_CURRENCY = {"USD": ("USD", 1.0), "USC": ("USD", 0.01)}
MIGRATION_NOTE = re.compile(r"mig\.\s*AT#\s*(\d+)", re.IGNORECASE)   # "mig. AT#100055" = migrated from AsterTrade


def _derive_versions(raw: pd.DataFrame, business_cols: list[str]) -> pd.DataFrame:
    """Turn daily full snapshots into a version history (change data capture by comparison)."""
    snapshots = sorted(raw["_extract_date"].unique())
    last_seen: dict[str, tuple] = {}      # trade_no -> (business values, row) of the latest version emitted
    version: dict[str, int] = {}
    rows = []
    for snap in snapshots:
        current = raw[raw["_extract_date"] == snap]
        # a trade number repeated inside one snapshot: keep the last row
        current = current.sort_values("_row_number").drop_duplicates("trade_no", keep="last")
        seen_now = set()
        for rec in current.to_dict("records"):
            key = rec["trade_no"]
            seen_now.add(key)
            values = tuple(rec[c] for c in business_cols)
            previous = last_seen.get(key)
            if previous is None or previous[0] != values or previous[1]["_deleted"]:
                version[key] = version.get(key, 0) + 1
                rec = {**rec, "_version_no": version[key], "_deleted": False}
                rows.append(rec)
                last_seen[key] = (values, rec)
        for key, (values, rec) in list(last_seen.items()):
            if key not in seen_now and not rec["_deleted"]:
                version[key] += 1
                gone = {**rec, "_version_no": version[key], "_deleted": True, "_extract_date": snap,
                        "_source_file": current["_source_file"].iloc[0] if len(current) else rec["_source_file"],
                        "_row_number": -1}
                rows.append(gone)
                last_seen[key] = (values, gone)
    return pd.DataFrame(rows)


def _parse_booked_on(text: str, entered: pd.Timestamp):
    """ISO or DD/MM/YYYY (house format). A few rows are MM/DD/YYYY: when both
    readings are possible, the one closest to the entry timestamp wins.
    Returns (date, used_non_standard_format)."""
    text = (text or "").strip()
    iso = pd.to_datetime(text, format="%Y-%m-%d", errors="coerce")
    if not pd.isna(iso):
        return iso, False
    dmy = pd.to_datetime(text, format="%d/%m/%Y", errors="coerce")
    mdy = pd.to_datetime(text, format="%m/%d/%Y", errors="coerce")
    candidates = [(d, flag) for d, flag in ((dmy, False), (mdy, True)) if not pd.isna(d)]
    if not candidates:
        return pd.NaT, False
    if len(candidates) == 2 and not pd.isna(entered):
        candidates.sort(key=lambda c: abs((entered.normalize() - c[0]).days))
    return candidates[0]


def to_canonical(bronze: dict[str, pd.DataFrame]):
    raw = bronze["trades"]
    business_cols = [c for c in raw.columns if c not in LINEAGE_COLUMNS]
    raw = raw.assign(trade_no=raw["trade_no"].str.strip())

    bad_key = raw["trade_no"].eq("")
    quarantine = raw.loc[bad_key].assign(source_system=SYSTEM, reason="MISSING_KEY")
    df = _derive_versions(raw[~bad_key], business_cols)
    if df.empty:
        df = pd.DataFrame(columns=list(raw.columns) + ["_version_no", "_deleted"])

    out = pd.DataFrame(index=df.index)
    out["dq_flags"] = ""
    out["source_system"] = SYSTEM
    out["source_contract_id"] = df["trade_no"]
    out["line_no"] = 1
    out["version_no"] = df["_version_no"]
    entered, revised = to_utc(df["entered_ts"]), to_utc(df["revised_ts"])
    out["created_ts"] = entered
    out["version_ts"] = revised.fillna(entered)
    # a deletion has no source timestamp: use the date of the snapshot it disappeared from
    deleted = df["_deleted"].astype(bool)
    out.loc[deleted, "version_ts"] = pd.to_datetime(df.loc[deleted, "_extract_date"])

    out["company_code"] = clean_code(df["legal_entity"])
    out["counterparty_code"] = clean_code(df["customer_account"])
    out["counterparty_name"] = clean_text(df["customer_name"])
    out["commodity_code"] = clean_code(df["commodity_label"])

    out["side"] = clean_code(df["buy_sell_flag"]).map(SIDE_MAP)

    parsed = [_parse_booked_on(t, e) for t, e in zip(df["booked_on"], entered)]
    out["trade_date"] = pd.to_datetime([p[0] for p in parsed])
    add_flag(out, [p[1] for p in parsed], "DATE_FORMAT_NONSTANDARD")
    add_flag(out, out["trade_date"].isna(), "INVALID_TRADE_DATE")

    out["quantity"] = to_number(df["volume"])
    out["quantity_uom"] = clean_code(df["volume_uom"])

    # agreed_rate is quoted in rate_unit, e.g. 'USD/BU' or 'USc/LB'
    rate_parts = clean_code(df["rate_unit"]).str.split("/", n=1, expand=True).reindex(columns=[0, 1])
    rate_ccy = rate_parts[0].map(lambda c: RATE_CURRENCY.get(c, (None, None))[0])
    rate_scale = rate_parts[0].map(lambda c: RATE_CURRENCY.get(c, (None, None))[1]).astype("float64")
    out["price"] = to_number(df["agreed_rate"]) * rate_scale
    out["price_uom"] = rate_parts[1]
    out["price_type"] = clean_code(df["pricing_basis"])     # FIXED | BASIS | HTA

    ccy = clean_code(df["currency_code"])
    ccy = ccy.map(CURRENCY_MAP).fillna(ccy)
    add_flag(out, ccy.isna() & rate_ccy.notna(), "CURRENCY_INFERRED")
    add_flag(out, ccy.notna() & rate_ccy.notna() & (ccy != rate_ccy), "CURRENCY_MISMATCH")
    out["currency"] = ccy.fillna(rate_ccy)

    periods = [parse_delivery_period(p) for p in df["delivery_period"]]
    out["delivery_start"] = pd.to_datetime([p[0] for p in periods])
    out["delivery_end"] = pd.to_datetime([p[1] for p in periods])
    add_flag(out, out["delivery_start"].isna(), "INVALID_DELIVERY_PERIOD")

    out["incoterm"] = None
    out["origin"] = clean_code(df["origin_country"])
    out["destination"] = clean_code(df["destination_country"])
    out["quality_spec"] = None

    out["status_src"] = clean_text(df["lifecycle"])
    out["status"] = clean_code(df["lifecycle"]).map(STATUS_MAP)
    out["is_deleted_in_source"] = deleted
    out["control_total_mt"] = float("nan")

    note = df["broker_note"].astype("object").map(lambda s: MIGRATION_NOTE.search(s or ""))
    out["migrated_from"] = note.map(lambda m: f"AsterTrade:{m.group(1)}" if m else None)

    out["source_file"] = df["_source_file"]
    out["extract_date"] = df["_extract_date"]
    out["source_row_number"] = df["_row_number"]
    return finalise(out), quarantine
