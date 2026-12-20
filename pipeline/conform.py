"""Silver: turn the union of all adapters' canonical rows into conformed rows.

This module is source-agnostic. It only knows the canonical schema and the
governance reference data, so a new source system gets all of it for free:

  1. resolve company / counterparty / commodity codes to global ids
  2. convert quantity and price to a common unit (metric tonnes)
  3. apply the DQ rules
  4. mark cross-system duplicates and intercompany trades
"""
from __future__ import annotations

import re

import pandas as pd

from .common import add_flag
from .quality import ERROR_CODES

_LEGAL_SUFFIXES = {"INC", "LTD", "LLC", "BV", "B", "V", "PTE", "SA", "FZE", "KK", "LTDA", "CO"}


def _name_key(name) -> str | None:
    """'Blue Harbour Milling B.V.' and 'BLUE HARBOUR MILLING BV' -> same key."""
    if not isinstance(name, str) or not name.strip():
        return None
    tokens = re.sub(r"[^A-Z0-9 ]", " ", name.upper()).split()
    return " ".join(t for t in tokens if t not in _LEGAL_SUFFIXES)


def _alias_lookup(aliases: pd.DataFrame, id_col: str) -> pd.DataFrame:
    a = aliases.copy()
    a["source_code"] = a["source_code"].str.strip().str.upper()
    dup = a[a.duplicated(["source_system", "source_code"], keep=False)]
    if len(dup):
        raise ValueError(f"reference data: ambiguous alias(es)\n{dup}")
    return a[["source_system", "source_code", id_col]]


def validate_reference(ref: dict[str, pd.DataFrame]) -> list[str]:
    """Referential checks on the governance data itself. Problems are reported, not fixed."""
    issues = []
    for domain, id_col in (("company", "global_company_id"), ("counterparty", "global_counterparty_id"),
                           ("commodity", "global_commodity_id")):
        master_ids = set(ref[f"{domain}_master"][id_col])
        dangling = sorted(set(ref[f"{domain}_aliases"][id_col]) - master_ids)
        if dangling:
            issues.append(f"{domain}_aliases points to ids missing from {domain}_master: {dangling}")
    names = ref["counterparty_master"].assign(k=ref["counterparty_master"]["legal_name"].map(_name_key))
    for key, grp in names.groupby("k"):
        if len(grp) > 1:
            issues.append(f"counterparty_master: possible duplicate party {sorted(grp['global_counterparty_id'])} ({key})")
    return issues


def conform(canonical: pd.DataFrame, ref: dict[str, pd.DataFrame]) -> pd.DataFrame:
    df = canonical.copy()
    df["contract_key"] = df["source_system"] + ":" + df["source_contract_id"]

    # ---- 1. reference resolution -------------------------------------------------
    for domain, code_col, id_col, flag in (
        ("company", "company_code", "global_company_id", "UNMAPPED_COMPANY"),
        ("counterparty", "counterparty_code", "global_counterparty_id", "UNMAPPED_COUNTERPARTY"),
        ("commodity", "commodity_code", "global_commodity_id", "UNMAPPED_COMMODITY"),
    ):
        lookup = _alias_lookup(ref[f"{domain}_aliases"], id_col).rename(columns={"source_code": code_col})
        df = df.merge(lookup, on=["source_system", code_col], how="left")
        add_flag(df, df[id_col].isna(), flag)

    cp = ref["counterparty_master"].rename(columns={"legal_name": "_cp_name", "status": "_cp_status"})
    df = df.merge(cp[["global_counterparty_id", "_cp_name", "is_internal", "_cp_status"]],
                  on="global_counterparty_id", how="left")
    df["is_intercompany"] = df["is_internal"].eq("Y")
    add_flag(df, df["_cp_status"].eq("INACTIVE"), "INACTIVE_COUNTERPARTY")
    src_name, master_name = df["counterparty_name"].map(_name_key), df["_cp_name"].map(_name_key)
    add_flag(df, src_name.notna() & master_name.notna() & (src_name != master_name), "COUNTERPARTY_NAME_MISMATCH")

    # ---- 2. unit conversion ------------------------------------------------------
    # generic factor if the unit has one, otherwise the commodity-specific factor (BU, BAG)
    generic = ref["uom_reference"].assign(f=pd.to_numeric(ref["uom_reference"]["factor_to_mt"], errors="coerce"))
    generic = generic.dropna(subset=["f"]).set_index("unit_code")["f"]
    specific = ref["uom_commodity_conversion"].assign(
        f=pd.to_numeric(ref["uom_commodity_conversion"]["factor_to_mt"], errors="coerce"))
    specific = specific.set_index(["unit_code", "global_commodity_id"])["f"].to_dict()

    def factor(unit_col: str) -> pd.Series:
        by_commodity = pd.Series(
            [specific.get(pair, float("nan")) for pair in zip(df[unit_col], df["global_commodity_id"])],
            index=df.index, dtype="float64")
        return df[unit_col].map(generic).astype("float64").fillna(by_commodity)

    qty_factor, price_factor = factor("quantity_uom"), factor("price_uom")
    df["quantity_mt"] = (df["quantity"] * qty_factor).round(4)
    df["price_per_mt"] = (df["price"] / price_factor).round(4)      # e.g. USD/BU -> USD/MT
    sign = df["side"].map({"BUY": 1.0, "SELL": -1.0})
    df["signed_quantity_mt"] = df["quantity_mt"] * sign                # + bought, - sold
    # FIXED = final flat price. HTA (hedge-to-arrive) = futures leg fixed, basis still open:
    # a full price level but provisional. BASIS = a differential to futures (can be
    # negative), so quantity x rate is not a contract value -> no notional.
    is_flat = df["price_type"].isin(["FIXED", "HTA"])
    df["notional_amount"] = (df["quantity_mt"] * df["price_per_mt"]).where(is_flat).round(2)

    # ---- 3. DQ rules -------------------------------------------------------------
    bad_qty = df["quantity"].isna() | (df["quantity"] <= 0)
    add_flag(df, bad_qty, "MISSING_QUANTITY")
    add_flag(df, ~bad_qty & df["global_commodity_id"].notna() & (qty_factor.isna() | price_factor.isna()),
             "UOM_NOT_CONVERTIBLE")
    add_flag(df, df["side"].isna(), "UNKNOWN_SIDE")
    add_flag(df, df["status"].isna(), "UNKNOWN_STATUS")
    add_flag(df, df["currency"].isna(), "MISSING_CURRENCY")
    add_flag(df, is_flat & (df["price"].isna() | (df["price"] <= 0)), "NON_POSITIVE_PRICE")
    add_flag(df, df["delivery_end"] < df["delivery_start"], "DELIVERY_WINDOW_INVERTED")
    add_flag(df, df["version_ts"] < df["created_ts"], "TIMESTAMP_INCONSISTENT")

    # price plausibility: compare with the median of the same commodity + currency
    priced = df[is_flat & (df["price_per_mt"] > 0)]
    median = priced.groupby(["global_commodity_id", "currency"])["price_per_mt"].median().rename("_median")
    ratio = df.merge(median, left_on=["global_commodity_id", "currency"], right_index=True, how="left")
    ratio = df["price_per_mt"] / ratio["_median"]
    add_flag(df, is_flat & (df["price_per_mt"] > 0) & ((ratio > 5) | (ratio < 0.2)), "PRICE_OUTLIER")

    # quantity plausibility: a tonnage 50x above or 1000x below the commodity median is
    # almost certainly a unit or keying error (e.g. kilograms typed into an MT field)
    qty_ratio = df["quantity_mt"] / df.groupby("global_commodity_id")["quantity_mt"].transform("median")
    add_flag(df, (qty_ratio > 50) | (qty_ratio < 0.001), "QUANTITY_OUTLIER")

    # trade date plausibility: contracts are entered on or right after the trade date
    entry_gap = (df["trade_date"] - df["created_ts"].dt.normalize()).dt.days.abs()
    add_flag(df, entry_gap > 30, "IMPLAUSIBLE_TRADE_DATE")

    # header total vs sum of the lines (only sources that supply a control total)
    version_key = ["contract_key", "version_no"]
    totals = df.groupby(version_key).agg(_sum=("quantity_mt", "sum"), _control=("control_total_mt", "max"))
    mismatch = totals[totals["_control"].notna() & ((totals["_sum"] - totals["_control"]).abs() > 0.5)].index
    add_flag(df, pd.MultiIndex.from_frame(df[version_key]).isin(mismatch), "CONTROL_TOTAL_MISMATCH")

    # version history completeness: versions should run 1..n with no holes
    stats = df.groupby("contract_key")["version_no"].agg(["nunique", "max"])
    gappy = stats[stats["nunique"] != stats["max"]].index
    df["is_current"] = df["version_no"] == df.groupby("contract_key")["version_no"].transform("max")
    add_flag(df, df["contract_key"].isin(gappy) & df["is_current"], "VERSION_GAP")

    # ---- 4. cross-system duplicates ---------------------------------------------
    # A row that says "migrated from X" means X (in the old system) is the same deal.
    # ASSUMPTION: the row in the system it was migrated TO is the survivor.
    links = df[df["migrated_from"].notna()].drop_duplicates("contract_key").set_index("migrated_from")["contract_key"]
    df["superseded_by"] = df["contract_key"].map(links)
    add_flag(df, df["superseded_by"].notna(), "SUPERSEDED_BY_MIGRATION")
    add_flag(df, df["migrated_from"].notna() & ~df["migrated_from"].isin(set(df["contract_key"])),
             "MIGRATION_SOURCE_NOT_FOUND")

    # ---- 5. verdict --------------------------------------------------------------
    codes = df["dq_flags"].map(lambda s: set(s.split("|")) - {""})
    df["dq_severity"] = codes.map(lambda c: "ERROR" if c & ERROR_CODES else ("WARN" if c else "OK"))
    df["is_analytics_ready"] = (df["dq_severity"].ne("ERROR") & ~df["is_deleted_in_source"]
                                & df["superseded_by"].isna())

    return df.drop(columns=["_cp_name", "_cp_status", "is_internal"]).sort_values(
        ["source_system", "source_contract_id", "version_no", "line_no"]).reset_index(drop=True)
