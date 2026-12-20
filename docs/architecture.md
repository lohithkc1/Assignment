# Architecture and data model

Two diagrams: (1) how the prototype evolves into a production pipeline, and (2) the data model consumers see.
GitHub renders the Mermaid blocks directly.

## 1. Data flow – prototype today, production target

Solid boxes with a ✅ exist in this repository. Everything else is what I would add for production.

```mermaid
flowchart LR
    subgraph SRC["Source systems"]
        A["AsterTrade<br/>revision rows, delta"]
        B["BluePeak<br/>daily full snapshot"]
        C["CinderFlow<br/>event log: headers + lines"]
        N["Next system<br/>(new adapter only)"]:::future
    end

    subgraph LAND["Landing zone (object storage)"]
        L["Files exactly as delivered<br/>immutable, partitioned by system / extract date"]
    end

    subgraph BRZ["Bronze – raw, append-only"]
        BR["✅ All columns as text + lineage<br/>(file, extract date, row number)<br/>✅ read by column name, schema drift reported<br/>Prod: Auto Loader / COPY INTO, Delta, file-level checkpoint"]
    end

    subgraph SLV["Silver – conformed"]
        AD["✅ Source adapters<br/>one module per system<br/>→ canonical contract-line-version"]
        CF["✅ Shared conform step<br/>reference resolution · unit conversion<br/>DQ rules · duplicates · intercompany"]
        Q["✅ quarantine<br/>(rows that cannot be keyed)"]
    end

    subgraph GLD["Gold – analytical"]
        F["✅ contract_line_current<br/>✅ contract_line_history"]
        D["✅ dim_company / counterparty / commodity"]
        M["✅ mart_commercial_summary<br/>Prod: more marts, FX-converted values"]
        DQ["✅ dq_issues · ref_unmapped"]
    end

    subgraph REF["Reference data (governance team)"]
        R["✅ aliases, masters, UoM factors<br/>Prod: versioned (SCD2) + FX rates"]
    end

    subgraph USE["Consumers"]
        BI["BI / dashboards"]
        AN["Analysts, risk, finance"]
        ST["Data stewards"]
    end

    A --> L
    B --> L
    C --> L
    N -.-> L
    L --> BR --> AD --> CF --> F
    AD --> Q
    R --> CF
    R --> D
    CF --> DQ
    F --> M
    D --> M
    F --> AN
    M --> BI
    DQ --> ST
    Q --> ST
    ST -. "fix aliases / source data" .-> R

    subgraph OPS["Platform services (production)"]
        O["Orchestration: one job per source, then conform + gold<br/>(Databricks Workflows / Airflow)"]:::future
        T["CI/CD: unit + scenario tests, dev → test → prod"]:::future
        MON["Monitoring: freshness, row-count reconciliation,<br/>DQ thresholds, alerts"]:::future
        GOV["Catalog, access control, lineage (Unity Catalog)"]:::future
    end

    classDef future stroke-dasharray: 5 5
```

### How each prototype piece changes at scale

| Concern | Prototype (this repo) | Production |
|---|---|---|
| Engine | pandas, one process | PySpark on Databricks (or any Spark). Adapters are column expressions and joins, so the logic ports one-to-one. The only row-by-row code is BluePeak snapshot comparison, which becomes a hash-compare `MERGE`. |
| Storage | Parquet + CSV files under `output/` | Delta tables in a catalog, one schema per layer |
| Load pattern | Full rebuild from all landed files (idempotent by construction) | Incremental: bronze appends new files only; silver `MERGE` on `(source_system, contract, line, version)`; gold `MERGE` on `(contract_key, line_no)` taking the highest version. The same keys make re-runs and late data safe. |
| Snapshot sources | Compare consecutive files in memory | Compare incoming snapshot to current silver state; guard deletes with a completeness check (row count vs previous day) so a truncated file cannot delete trades |
| Schema drift | New columns reported; missing required column stops that source | Same policy, plus schema evolution on bronze and an alert on the drift report |
| Reference data | Latest files, read each run | Versioned tables with validity dates, so history can be re-conformed with the mapping valid at the time; unmapped codes re-resolve automatically when governance adds the alias |
| Data quality | Flags on the row + `dq_issues` + `quarantine` | Same model, plus thresholds that fail or warn the job (e.g. unmapped share > x%), and a steward dashboard on `dq_issues` / `ref_unmapped` |
| Failure isolation | One process | One task per source; a failed source does not block the others, gold is built from whatever silver is current, with freshness shown per source |
| Onboarding a system | Add `pipeline/sources/<system>.py`, register it, add aliases | Same, plus a contract test for the adapter and a config entry for its schedule |

## 2. Data model (gold)

```mermaid
erDiagram
    CONTRACT_LINE_CURRENT }o--|| DIM_COMPANY : global_company_id
    CONTRACT_LINE_CURRENT }o--o| DIM_COUNTERPARTY : global_counterparty_id
    CONTRACT_LINE_CURRENT }o--|| DIM_COMMODITY : global_commodity_id
    CONTRACT_LINE_HISTORY ||--o{ DQ_ISSUES : "contract_key, line_no, version_no"
    CONTRACT_LINE_CURRENT ||--|{ CONTRACT_LINE_HISTORY : "latest version of"

    CONTRACT_LINE_CURRENT {
        string contract_key PK "source_system:source_contract_id"
        int line_no PK
        int version_no "source revision / event seq / derived"
        string global_company_id FK
        string global_counterparty_id FK
        string global_commodity_id FK
        boolean is_intercompany
        string side "BUY | SELL"
        string status "ACTIVE | COMPLETED | CANCELLED"
        date trade_date
        date delivery_start
        date delivery_end
        double quantity_mt "metric tonnes"
        double signed_quantity_mt "plus bought, minus sold"
        double price_per_mt "in contract currency"
        string price_type "FIXED | HTA | BASIS"
        string currency "ISO 4217, not converted"
        double notional_amount "null for BASIS"
        boolean is_analytics_ready
        string dq_severity "OK | WARN | ERROR"
        string dq_flags
        string source_file "lineage"
    }
    CONTRACT_LINE_HISTORY {
        string contract_key PK
        int line_no PK
        int version_no PK
        boolean is_current
        string same_columns_as_current
    }
    DIM_COMPANY {
        string global_company_id PK
        string legal_name
        string region
        string functional_currency
    }
    DIM_COUNTERPARTY {
        string global_counterparty_id PK
        string legal_name
        string country_code
        string is_internal
        string status
    }
    DIM_COMMODITY {
        string global_commodity_id PK
        string commodity_name
        string commodity_group
    }
    DQ_ISSUES {
        string contract_key
        int line_no
        int version_no
        string rule
        string severity
    }
```

**Grain.** One row per contract line. AsterTrade and BluePeak contracts have one line; a CinderFlow deal can have
several lines with different prices and delivery windows, so the line is the lowest grain that keeps price and
delivery correct. Count contracts with `COUNT(DISTINCT contract_key)`.
