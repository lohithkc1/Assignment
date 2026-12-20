"""Run the whole pipeline locally:  python run_pipeline.py [--as-of YYYY-MM-DD]

bronze (raw files)  ->  silver (canonical + conformed)  ->  gold (analytical tables)

The run is a full, deterministic rebuild from the landed files, so it is
idempotent: running it twice, or running day 1 and then day 1 + day 2, gives
the same result as a single run over the same files.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from pipeline import bronze, conform, gold
from pipeline.sources import ADAPTERS

ROOT = Path(__file__).resolve().parent


def run(data_dir: Path, output_dir: Path, as_of: str | None = None, write: bool = True) -> dict:
    ref = bronze.ingest_reference(data_dir / "reference")
    report = {"as_of": as_of or "all delivered files", "reference_issues": conform.validate_reference(ref),
              "schema_drift": [], "sources": {}}

    canonical, quarantine, bronze_tables = [], [], {}
    for adapter in ADAPTERS:
        landed = {}
        for dataset, (pattern, required) in adapter.DATASETS.items():
            landed[dataset], drift = bronze.ingest_dataset(data_dir / "sources", adapter.SYSTEM, dataset, pattern,
                                                           required, as_of)
            report["schema_drift"] += drift
            bronze_tables[f"{adapter.SYSTEM.lower()}_{dataset}"] = landed[dataset]
        rows, rejected = adapter.to_canonical(landed)
        canonical.append(rows)
        if len(rejected):
            quarantine.append(rejected.astype(str))
        report["sources"][adapter.SYSTEM] = {
            "rows_landed": {name: len(df) for name, df in landed.items()},
            "canonical_line_versions": len(rows),
            "contracts": int(rows["source_contract_id"].nunique()),
            "quarantined_rows": len(rejected),
        }

    silver = conform.conform(pd.concat(canonical, ignore_index=True), ref)
    tables = gold.build_gold(silver, ref)
    tables["quarantine"] = pd.concat(quarantine, ignore_index=True) if quarantine else pd.DataFrame(columns=["reason"])

    current = tables["contract_line_current"]
    report["gold"] = {
        "contract_lines_current": len(current),
        "contracts_current": int(current["contract_key"].nunique()),
        "analytics_ready_lines": int(current["is_analytics_ready"].sum()),
        "by_severity": current["dq_severity"].value_counts().to_dict(),
        "deleted_in_source": int(current["is_deleted_in_source"].sum()),
        "superseded_by_migration": int(current["superseded_by"].notna().sum()),
        "intercompany_lines": int(current["is_intercompany"].sum()),
        "dq_rules_fired_on_current": tables["dq_issues"].query("is_current")["rule"].value_counts().to_dict(),
        "unmapped_codes": len(tables["ref_unmapped"]),
    }

    if write:
        for layer, group in (("bronze", bronze_tables), ("silver", {"contract_line_version": silver}), ("gold", tables)):
            (output_dir / layer).mkdir(parents=True, exist_ok=True)
            for name, df in group.items():
                df.to_parquet(output_dir / layer / f"{name}.parquet", index=False)
                if layer == "gold":     # CSV copy so the result can be opened without tooling
                    df.to_csv(output_dir / layer / f"{name}.csv", index=False)
        (output_dir / "run_report.json").write_text(json.dumps(report, indent=2, default=str))
    return {"report": report, "silver": silver, **tables}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "output")
    parser.add_argument("--as-of", help="only use extracts delivered up to this date (YYYY-MM-DD)")
    args = parser.parse_args()
    result = run(args.data_dir, args.output_dir, args.as_of)
    print(json.dumps(result["report"], indent=2, default=str))
    print(f"\nTables written to {args.output_dir}/(bronze|silver|gold)")
