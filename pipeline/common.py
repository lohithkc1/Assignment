"""Shared helpers: the canonical schema, DQ-flag handling and small parsers.

Everything in here is source-agnostic. Source-specific knowledge lives in
pipeline/sources/<system>.py and nowhere else.
"""
from __future__ import annotations

import re

import pandas as pd

# --------------------------------------------------------------------------
# Canonical "contract line version" schema.
# Grain: one row per source system + contract + line + version.
# Every source adapter must return exactly these columns.
# --------------------------------------------------------------------------
CANONICAL_COLUMNS = [
    # identity / versioning
    "source_system", "source_contract_id", "line_no", "version_no", "version_ts", "created_ts",
    # who / what (source codes - resolved to global ids in conform.py)
    "company_code", "counterparty_code", "counterparty_name", "commodity_code",
    # commercial terms
    "side", "trade_date", "quantity", "quantity_uom",
    "price", "price_uom", "price_type", "currency",
    "delivery_start", "delivery_end", "incoterm", "origin", "destination", "quality_spec",
    # lifecycle
    "status", "status_src", "is_deleted_in_source",
    # cross-checks / links supplied by the source
    "control_total_mt", "migrated_from",
    # data quality + lineage
    "dq_flags", "source_file", "extract_date", "source_row_number",
]

LINEAGE_COLUMNS = ["_source_file", "_extract_date", "_row_number", "_ingested_at"]

CANONICAL_STATUS = ("ACTIVE", "COMPLETED", "CANCELLED")


# --------------------------------------------------------------------------
# DQ flags are carried on the row as a '|'-separated string of rule codes.
# The rule catalogue (severity + description) is in pipeline/quality.py.
# --------------------------------------------------------------------------
def add_flag(df: pd.DataFrame, mask, code: str) -> None:
    """Append `code` to dq_flags for the rows where mask is True (in place)."""
    mask = pd.Series(mask, index=df.index).fillna(False).astype(bool)
    if mask.any():
        df.loc[mask, "dq_flags"] = df.loc[mask, "dq_flags"].map(
            lambda s: code if not s else (s if code in s.split("|") else f"{s}|{code}")
        )


# --------------------------------------------------------------------------
# Parsers. All of them return null instead of raising: a bad value in one
# field must never stop the load, it becomes a DQ flag on the row.
# --------------------------------------------------------------------------
def clean_code(s: pd.Series) -> pd.Series:
    """Trim + upper-case a code column; empty string becomes null."""
    out = s.astype("object").where(s.notna(), None).map(lambda v: v.strip().upper() if isinstance(v, str) else v)
    return out.where(out != "", None)


def clean_text(s: pd.Series) -> pd.Series:
    out = s.astype("object").where(s.notna(), None).map(lambda v: v.strip() if isinstance(v, str) else v)
    return out.where(out != "", None)


def to_number(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s.astype("object").map(lambda v: v.strip() if isinstance(v, str) else v), errors="coerce")


def to_date(s: pd.Series, fmt: str = "%Y-%m-%d") -> pd.Series:
    """Strict date parse. '2026-02-30' -> NaT rather than a guessed date."""
    return pd.to_datetime(s, format=fmt, errors="coerce")


def to_utc(s: pd.Series) -> pd.Series:
    """Parse timestamps to tz-naive UTC. Offsets in the text are honoured;
    text without an offset is assumed to already be UTC."""
    ts = pd.to_datetime(s.where(s.astype("object").map(bool), None), errors="coerce", utc=True, format="ISO8601")
    return ts.dt.tz_localize(None).astype("datetime64[ns]")


_MONTHS = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], start=1)}


def parse_delivery_period(text) -> tuple[pd.Timestamp, pd.Timestamp]:
    """'2026-10' | 'Q3-2026' | 'Sep-26'  ->  (first day, last day). Unknown -> (NaT, NaT)."""
    if not isinstance(text, str):
        return pd.NaT, pd.NaT
    t = text.strip().upper()
    year = month_from = month_to = None
    if m := re.fullmatch(r"(\d{4})-(\d{2})", t):
        year, month_from = int(m[1]), int(m[2])
        month_to = month_from
    elif m := re.fullmatch(r"Q([1-4])-(\d{4})", t):
        year, month_from = int(m[2]), 3 * int(m[1]) - 2
        month_to = month_from + 2
    elif (m := re.fullmatch(r"([A-Z]{3})-(\d{2})", t)) and m[1] in _MONTHS:
        year, month_from = 2000 + int(m[2]), _MONTHS[m[1]]
        month_to = month_from
    if year is None or not 1 <= month_from <= 12:
        return pd.NaT, pd.NaT
    start = pd.Timestamp(year=year, month=month_from, day=1)
    end = pd.Timestamp(year=year, month=month_to, day=1) + pd.offsets.MonthEnd(0)
    return start, end


def finalise(df: pd.DataFrame) -> pd.DataFrame:
    """Enforce the canonical contract: exact column set, order and key types."""
    missing = [c for c in CANONICAL_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"adapter did not populate canonical columns: {missing}")
    out = df[CANONICAL_COLUMNS].copy()
    out["line_no"] = out["line_no"].astype("int64")
    out["version_no"] = out["version_no"].astype("int64")
    out["is_deleted_in_source"] = out["is_deleted_in_source"].astype(bool)
    for c in ("quantity", "price", "control_total_mt"):
        out[c] = out[c].astype("float64")
    for c in ("trade_date", "delivery_start", "delivery_end", "version_ts", "created_ts"):
        out[c] = pd.to_datetime(out[c]).astype("datetime64[ns]")
    return out.reset_index(drop=True)
