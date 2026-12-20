# Meridian Harvest – commercial data consolidation (prototype)

Take-home assignment: consolidate contract data from three trading systems (AsterTrade, BluePeak, CinderFlow)
into one analytical dataset, in a way that extends to further systems.

| Deliverable | Where |
|---|---|
| Code | `run_pipeline.py`, `pipeline/`, `tests/` |
| Architecture / design artifact | [`docs/architecture.md`](docs/architecture.md) (data flow + data model, Mermaid) |
| README | this file |
| Supporting note: what profiling found and how each issue is handled | [`docs/data_findings.md`](docs/data_findings.md) |

## How to run

Requires Python 3.10+. No paid infrastructure, no Java, no database.

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# place the supplied files (see "Data location" below), then:
python run_pipeline.py                      # all delivered extracts
python run_pipeline.py --as-of 2026-09-15   # only day 1, to see how day 2 changes the result
pytest -q                                   # 20 tests
```

**Data location.** The supplied CSVs go in `data/sources/` (the 8 extract files) and `data/reference/`
(the 8 reference files), the same layout as the candidate package.

**Output** is written to `output/`:

| Path | Content |
|---|---|
| `output/gold/contract_line_current` | The consolidated fact: one row per contract line, latest version, conformed ids, metric tonnes, price per MT, DQ verdict, lineage |
| `output/gold/contract_line_history` | Every version of every line |
| `output/gold/dim_company`, `dim_counterparty`, `dim_commodity` | Dimensions from governance masters |
| `output/gold/mart_commercial_summary` | Example aggregate: volume and value by company, commodity, side, status, currency, delivery month |
| `output/gold/dq_issues`, `ref_unmapped`, `quarantine` | What failed which rule; codes governance needs to map; rows that could not be loaded |
| `output/silver`, `output/bronze` | Intermediate layers |
| `output/run_report.json` | Row counts per stage, schema drift, DQ summary (also printed) |

Gold tables are written as Parquet and as CSV (to open without tooling).

Result on the supplied data: 477 contracts / 568 contract lines in the current view, 503 lines analytics-ready,
1 row quarantined, 10 source codes reported as unmapped.

## Approach in one paragraph

Bronze lands every file untouched as text with lineage. Each source has one **adapter** that knows that system's
format and delivery pattern and emits a common **canonical contract-line-version** schema. From there on everything
is shared and source-agnostic: resolving codes against the governance reference data, converting to metric tonnes,
applying data-quality rules, and building the gold tables. A new trading system needs one adapter module and its
alias rows; nothing downstream changes.

```
data/sources ─► bronze ─► adapters (astertrade | bluepeak | cinderflow) ─► canonical ─► conform ─► gold
                                                              data/reference ───────────┘
```

## Key assumptions

Each is a decision I would confirm with the business; most are one-line changes.

1. **Prices in AsterTrade and CinderFlow are per metric tonne and flat**, whatever the quantity unit. Neither system
   states a price unit; prices on KG rows are in the same range as on MT rows.
2. **CinderFlow `TON` means metric tonne**, not the US short ton in the governance table. The header total matches the
   plain sum of lines for 37 of 38 deals with TON lines and never matches the short-ton conversion. Rows are flagged
   `UOM_INTERPRETED`.
3. **The highest version number is the current state**, not the most recently delivered row.
4. **A trade missing from a later BluePeak snapshot was deleted in the source.** This assumes snapshots are complete.
5. **For a migrated contract (`mig. AT#100055`) the row in the destination system survives**; the legacy row is kept
   but excluded from analytics-ready data.
6. **BluePeak slash dates are day-first.** Read that way, all but four agree with the entry timestamp to within a
   day; three are month-first and one is not a real date. The entry timestamp breaks ties.
7. **AsterTrade timestamps are UTC** (the file has no offset). CinderFlow `trade_date` is the local business date.
8. **Status mapping** to `ACTIVE / COMPLETED / CANCELLED`: OPEN, CONFIRMED, Live → ACTIVE; SETTLED, Closed →
   COMPLETED; CANCELLED, Void → CANCELLED. The source value is kept in `status_src`.
9. **HTA rates are treated as a provisional full price** (they are at flat-price levels in the data); **BASIS rates are
   differentials**, so those rows have no `notional_amount`.

## Important design decisions

- **Grain is the contract line.** CinderFlow deals have several lines with different prices and delivery windows.
  A contract-level row would have to average or drop them.
- **Adapter + canonical schema** is the extension point. Source knowledge (formats, code values, how change is
  delivered) is confined to `pipeline/sources/`. The three adapters deliberately cover three different change
  patterns: revision rows, full snapshots, and an event log.
- **Bad data is flagged, not dropped and not repaired.** Every row that can be keyed reaches gold with `dq_flags`,
  `dq_severity` and `is_analytics_ready`. Errors (no quantity, unmapped company or commodity, no conversion factor,
  unknown side) exclude the row from the mart; warnings do not. Row counts therefore reconcile to the source, and
  consumers choose how strict to be. Only rows that cannot be keyed go to `quarantine`.
- **Engineering does not invent master data.** `Maize`, `MH-AP`, `P009` and the other unmapped codes are reported
  in `ref_unmapped` for the governance team instead of being mapped by guesswork. Only case and whitespace are
  normalised before lookup. When governance adds an alias, the next run resolves the rows.
- **No currency conversion.** No FX rates were supplied, so amounts stay in contract currency and the mart groups
  by currency. Summing USD, EUR, SGD and CNY would be wrong.
- **Double counting is made visible**: intercompany trades (booked by both Meridian entities) carry
  `is_intercompany`; the migrated contract carries `superseded_by`.
- **Idempotent full rebuild.** The prototype recomputes from all landed files, so re-runs and late files cannot
  corrupt state. The keys that make this safe are the same ones a production `MERGE` would use.
- **Read by column name, everything as text in bronze.** This is what makes the re-ordered AsterTrade day-2 file a
  non-event and keeps values such as `2026-02-30` visible for diagnosis.
- **pandas, not Spark.** About 1,300 rows; pandas keeps the reviewer's setup to one `pip install`. The transforms
  are joins and column expressions that port directly to PySpark (see the table in the design artifact).

## Deliberately not implemented (timebox)

- Currency conversion to a reporting currency (needs an FX source and a rate-date rule).
- Automatic pairing and elimination of the two legs of intercompany trades; they are only flagged.
- Incremental processing and `MERGE`; the prototype rebuilds everything.
- Versioned (SCD2) reference data. The latest mapping is applied to all history.
- Port / country standardisation; `origin` and `destination` hold port names or country codes as delivered.
- Source-specific extra attributes (`broker_code`, `desk`, `broker_note`) are in bronze only.
- Fuzzy detection of duplicate master records (e.g. `GCP-002` / `GCP-010`).
- Orchestration, CI, alerting, access control.

## What I would add or change for production

Summarised here; the design artifact has the diagram and a prototype-to-production table.

- Delta tables on Databricks (or equivalent): bronze via Auto Loader, silver and gold via incremental `MERGE`.
- One job task per source so a late or broken source does not block the others; freshness tracked per source.
- DQ thresholds that fail or warn the job, and a steward-facing view over `dq_issues` and `ref_unmapped`.
- A completeness guard before applying snapshot deletes (a truncated file must not delete trades).
- Reference data with validity dates, plus FX rates, owned by governance.
- Adapter contract tests in CI; code values and mappings moved from Python constants to reviewed config.
- Reconciliation of row counts and tonnage between source extract and gold on every run.

## AI tools

<!-- Edit this section so it describes exactly what you did. -->
I used Claude (Anthropic) for this assignment: to profile the supplied files, to draft the pipeline code, the tests,
the Mermaid diagrams and this README. I reviewed the findings against the raw files, ran the pipeline and tests
locally, and I am responsible for the assumptions and design decisions described above.
