"""Bronze: land every delivered file exactly as received.

* every column is read as text - no type inference, so nothing is silently
  coerced or lost ('2026-02-30', ' p004', '' all survive);
* columns are addressed by NAME, never by position, so a re-ordered file
  (AsterTrade day 2) loads correctly;
* unexpected columns are kept and reported as schema drift; a MISSING
  required column stops that source, because we cannot build the contract;
* lineage (file, extract date, row number) is stamped on every row.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd


def ingest_dataset(source_dir: Path, system: str, dataset: str, pattern: str,
                   required: list[str], as_of: str | None = None):
    """Read all files of one dataset. Returns (dataframe, list of drift notes)."""
    frames, drift = [], []
    known: set[str] | None = None
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for path in sorted(source_dir.glob("*.csv")):
        m = re.fullmatch(pattern, path.name)
        if not m:
            continue
        extract_date = datetime.strptime(m.group(1), "%Y%m%d").strftime("%Y-%m-%d")
        if as_of and extract_date > as_of:
            continue

        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
        df.columns = [c.strip() for c in df.columns]

        missing = [c for c in required if c not in df.columns]
        if missing:
            raise ValueError(f"{path.name}: required column(s) missing {missing} - refusing to load {system}")
        if known is not None and set(df.columns) != known:
            added, removed = sorted(set(df.columns) - known), sorted(known - set(df.columns))
            drift.append({"source_system": system, "dataset": dataset, "file": path.name,
                          "columns_added": added, "columns_removed": removed})
        known = set(df.columns) if known is None else known | set(df.columns)

        df["_source_file"] = path.name
        df["_extract_date"] = extract_date
        df["_row_number"] = range(2, len(df) + 2)  # 1-based, header is line 1
        df["_ingested_at"] = ingested_at
        frames.append(df)

    if not frames:
        return pd.DataFrame(columns=required + ["_source_file", "_extract_date", "_row_number", "_ingested_at"]), drift
    # union by name: a column that only exists in later files is '' for earlier ones
    # (same representation as an empty cell, so rows stay comparable across schema versions)
    return pd.concat(frames, ignore_index=True, sort=False).fillna(""), drift


def ingest_reference(reference_dir: Path) -> dict[str, pd.DataFrame]:
    """Reference/master data as delivered by the governance team (text, trimmed)."""
    ref = {}
    for path in sorted(reference_dir.glob("*.csv")):
        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
        ref[path.stem] = df.apply(lambda col: col.str.strip())
    expected = {"commodity_aliases", "commodity_master", "company_aliases", "company_master",
                "counterparty_aliases", "counterparty_master", "uom_reference", "uom_commodity_conversion"}
    if missing := expected - set(ref):
        raise FileNotFoundError(f"reference files missing in {reference_dir}: {sorted(missing)}")
    return ref
