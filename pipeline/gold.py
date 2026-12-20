"""Gold: the tables analytical consumers read.

  contract_line_current   one row per contract line, latest version  (the fact table)
  contract_line_history   every version of every contract line       (audit / as-was reporting)
  dim_company / dim_counterparty / dim_commodity                      (governance masters)
  dq_issues               one row per row x rule that fired
  ref_unmapped            source codes with no governance alias       (work list for governance)
  mart_commercial_summary example aggregate built only from analytics-ready rows
"""
from __future__ import annotations

import pandas as pd

from .quality import RULES

FACT_COLUMNS = [
    "contract_key", "source_system", "source_contract_id", "line_no", "version_no", "version_ts", "created_ts",
    "global_company_id", "global_counterparty_id", "global_commodity_id", "is_intercompany",
    "side", "status", "trade_date", "delivery_start", "delivery_end",
    "quantity_mt", "signed_quantity_mt", "price_per_mt", "price_type", "currency", "notional_amount",
    "incoterm", "origin", "destination", "quality_spec",
    # as delivered, for traceability
    "company_code", "counterparty_code", "counterparty_name", "commodity_code",
    "quantity", "quantity_uom", "price", "price_uom", "status_src",
    # state + quality
    "is_current", "is_deleted_in_source", "superseded_by", "is_analytics_ready", "dq_severity", "dq_flags",
    # lineage
    "source_file", "extract_date", "source_row_number",
]


def build_gold(silver: pd.DataFrame, ref: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    history = silver[FACT_COLUMNS]
    current = history[history["is_current"]].reset_index(drop=True)

    key = ["contract_key", "line_no"]
    if current.duplicated(key).any():
        raise AssertionError("contract_line_current is not unique on (contract_key, line_no)")

    # one row per rule that fired
    issues = history[history["dq_flags"] != ""].assign(rule=lambda d: d["dq_flags"].str.split("|")).explode("rule")
    issues["severity"] = issues["rule"].map(lambda r: RULES[r][0])
    issues["description"] = issues["rule"].map(lambda r: RULES[r][1])
    issues = issues[["contract_key", "line_no", "version_no", "is_current", "rule", "severity", "description",
                     "source_system", "source_file", "source_row_number"]].reset_index(drop=True)

    # codes the governance team needs to map, with how much business sits behind each
    unmapped = []
    for domain, code_col, id_col in (("company", "company_code", "global_company_id"),
                                     ("counterparty", "counterparty_code", "global_counterparty_id"),
                                     ("commodity", "commodity_code", "global_commodity_id")):
        miss = current[current[id_col].isna()]
        grouped = miss.groupby(["source_system", code_col], dropna=False).agg(
            contracts=("contract_key", "nunique"), example_contract=("contract_key", "min")).reset_index()
        grouped.insert(1, "domain", domain)
        unmapped.append(grouped.rename(columns={code_col: "source_code"}))
    unmapped = pd.concat(unmapped, ignore_index=True)

    ready = current[current["is_analytics_ready"]].copy()
    ready["delivery_month"] = ready["delivery_start"].dt.strftime("%Y-%m")
    mart = ready.groupby(
        ["global_company_id", "global_commodity_id", "side", "status", "is_intercompany", "currency", "delivery_month"],
        dropna=False,
    ).agg(contracts=("contract_key", "nunique"), lines=("line_no", "size"), quantity_mt=("quantity_mt", "sum"),
          # stays null (not 0) when no line in the group has a contract value, e.g. BASIS-only groups
          notional_amount=("notional_amount", lambda s: s.sum(min_count=1))).reset_index()
    mart = mart.merge(ref["company_master"][["global_company_id", "legal_name", "region"]], on="global_company_id", how="left")
    mart = mart.merge(ref["commodity_master"][["global_commodity_id", "commodity_name", "commodity_group"]],
                      on="global_commodity_id", how="left")

    return {
        "contract_line_current": current,
        "contract_line_history": history,
        "dim_company": ref["company_master"],
        "dim_counterparty": ref["counterparty_master"],
        "dim_commodity": ref["commodity_master"],
        "dq_issues": issues,
        "ref_unmapped": unmapped,
        "mart_commercial_summary": mart,
    }
