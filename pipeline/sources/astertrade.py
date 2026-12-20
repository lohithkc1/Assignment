"""AsterTrade adapter.

Delivery pattern : one row per contract REVISION. Day 1 is the full history,
                   day 2 is a delta (new revisions + new contracts), which can
                   also contain re-sent rows and late revisions.
Version          : `revision` (source-assigned). The current state is the
                   highest revision, NOT the most recently delivered row.
Grain            : one line per contract.
"""
from __future__ import annotations

import pandas as pd

from ..common import LINEAGE_COLUMNS, add_flag, clean_code, clean_text, finalise, to_date, to_number, to_utc

SYSTEM = "AsterTrade"
DATASETS = {
    "contracts": (
        r"AsterTrade_contracts_(\d{8})\.csv",
        ["contract_id", "revision", "company_code", "product_code", "counterparty_ref", "side", "trade_date",
         "quantity", "uom", "unit_price", "currency", "delivery_start", "delivery_end", "load_port",
         "discharge_port", "incoterm", "status", "created_at", "modified_at", "quality_spec"],
    )
}

SIDE_MAP = {"BUY": "BUY", "B": "BUY", "SELL": "SELL", "S": "SELL"}
UOM_MAP = {"M/T": "MT"}  # spelling variant used by some AsterTrade users
STATUS_MAP = {"OPEN": "ACTIVE", "CONFIRMED": "ACTIVE", "SETTLED": "COMPLETED", "CANCELLED": "CANCELLED"}


def to_canonical(bronze: dict[str, pd.DataFrame]):
    raw = bronze["contracts"]
    business_cols = [c for c in raw.columns if c not in LINEAGE_COLUMNS]

    # 1. identical rows delivered more than once (same file or re-sent next day) -> keep the first
    df = raw.sort_values(["_extract_date", "_row_number"]).drop_duplicates(subset=business_cols, keep="first").copy()
    df["dq_flags"] = ""

    # 2. same (contract, revision) with DIFFERENT content -> keep the latest modification, flag it
    df["_modified"] = to_utc(df["modified_at"])
    key = ["contract_id", "revision"]
    df = df.sort_values(key + ["_modified", "_extract_date", "_row_number"])
    conflict = df.duplicated(key, keep=False)
    df = df.drop_duplicates(key, keep="last")
    add_flag(df, conflict.reindex(df.index), "DUPLICATE_KEY_CONFLICT")

    out = pd.DataFrame(index=df.index)
    out["source_system"] = SYSTEM
    out["source_contract_id"] = df["contract_id"].str.strip()
    out["line_no"] = 1
    out["version_no"] = to_number(df["revision"])
    out["version_ts"] = df["_modified"]          # no offset in the file: assumed UTC
    out["created_ts"] = to_utc(df["created_at"])

    out["company_code"] = clean_code(df["company_code"])
    out["counterparty_code"] = clean_code(df["counterparty_ref"])
    out["counterparty_name"] = None
    out["commodity_code"] = clean_code(df["product_code"])

    out["side"] = clean_code(df["side"]).map(SIDE_MAP)
    out["trade_date"] = to_date(df["trade_date"])
    out["quantity"] = to_number(df["quantity"])
    uom = clean_code(df["uom"])
    out["quantity_uom"] = uom.map(UOM_MAP).fillna(uom)
    out["price"] = to_number(df["unit_price"])
    out["price_uom"] = "MT"      # ASSUMPTION: unit_price is per metric tonne whatever the quantity uom is
    out["price_type"] = "FIXED"  # ASSUMPTION: AsterTrade only books flat-price contracts
    out["currency"] = clean_code(df["currency"])
    out["delivery_start"] = to_date(df["delivery_start"])
    out["delivery_end"] = to_date(df["delivery_end"])
    out["incoterm"] = clean_code(df["incoterm"])
    out["origin"] = clean_text(df["load_port"])
    out["destination"] = clean_text(df["discharge_port"])
    out["quality_spec"] = clean_text(df["quality_spec"])

    out["status_src"] = clean_text(df["status"])
    out["status"] = clean_code(df["status"]).map(STATUS_MAP)
    out["is_deleted_in_source"] = False
    out["control_total_mt"] = float("nan")
    out["migrated_from"] = None

    out["dq_flags"] = df["dq_flags"]
    add_flag(out, out["trade_date"].isna(), "INVALID_TRADE_DATE")
    add_flag(out, out["delivery_start"].isna() | out["delivery_end"].isna(), "INVALID_DELIVERY_PERIOD")

    out["source_file"] = df["_source_file"]
    out["extract_date"] = df["_extract_date"]
    out["source_row_number"] = df["_row_number"]

    # a row we cannot key is unusable -> quarantine instead of guessing
    bad_key = out["source_contract_id"].eq("") | out["version_no"].isna()
    quarantine = df.loc[bad_key, business_cols + LINEAGE_COLUMNS].assign(source_system=SYSTEM, reason="MISSING_KEY")
    return finalise(out[~bad_key]), quarantine
