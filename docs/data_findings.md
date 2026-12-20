# What the data profiling found, and what the pipeline does about it

I profiled every file before writing any code. The design follows from these findings.
Contract ids are given so each point can be checked in the raw files.

## Delivery patterns (the three systems deliver change differently)

| System | What a file contains | Day 2 file | How the current state is derived |
|---|---|---|---|
| AsterTrade | One row per contract **revision** | **Delta**: 8 new revisions, 11 new contracts, 2 rows re-sent unchanged | Highest `revision` per contract |
| BluePeak | One row per trade, **no version** | **Full snapshot** again: 11 trades changed, 7 new, 2 missing | Compare consecutive snapshots; changed row = new version, missing row = deleted in source |
| CinderFlow | **Event log** in two files: headers (NEW / AMEND / STATUS / CANCEL) and lines | **Delta** of events | Highest `event_seq`; lines come from the latest NEW/AMEND at or before it, because STATUS and CANCEL events carry no lines |

## Findings by theme

| # | Finding | Example | Handling |
|---|---|---|---|
| 1 | Column order changed and a column was added between day 1 and day 2 | AsterTrade day 2: `trade_date`/`side` swapped, new `broker_code` | Columns read by name; added columns reported in `run_report.json`; a missing required column stops that source |
| 2 | Late-arriving older version | AsterTrade `100014`: rev 1 and 3 on day 1, rev 2 on day 2. CinderFlow `CF-26-0030` seq 2 on day 2 | Current = highest version number, never "last delivered". `VERSION_GAP` flag while the hole exists |
| 3 | Same key, different content | AsterTrade `100002` rev 2 twice (14,750 vs 15,250 MT). CinderFlow `CF-26-0001` seq 2 twice | Latest modification kept, `DUPLICATE_KEY_CONFLICT` flag |
| 4 | Exact duplicate rows and re-sent rows | AsterTrade `100143` rev 2; `100003`, `100142` re-sent on day 2; CinderFlow `CF-26-0026` | Dropped silently (identical content) |
| 5 | Hard deletes in a snapshot source | BluePeak `100216`, `100234` absent on day 2 | Kept with `is_deleted_in_source = true`, excluded from analytics-ready rows |
| 6 | Orphan line, event without predecessor | CinderFlow `CF-26-0152` has a line but no header; `CF-26-0151` starts at seq 2 | Orphan goes to `quarantine`; `CF-26-0151` is loaded with `VERSION_GAP` |
| 7 | Codes with stray case / whitespace | `mh-eu`, `' p004'`, `'WHT-HRW '`, `'Wheat '`, `' CP-506 '` | Trim + upper-case before alias lookup |
| 8 | Codes with no governance alias | Companies `MH-AP`, `MHBR`, `DXB`; counterparties `P009`, `AC-108`, `CP-506`; commodities `SOY-ML`, `Maize`, `Soya Beans`, `10099` | **Not guessed.** Row kept, flagged, listed in `ref_unmapped` for governance. Unmapped company or commodity makes the row not analytics-ready |
| 9 | Alias that looks wrong | BluePeak `AC-103` maps to Stonebridge Imports, but every one of its trades names the customer "CRESCENT KITCHENS PTE"; `AC-104` trade `100131` names Redwood Provisions | Governance mapping applied as given; `COUNTERPARTY_NAME_MISMATCH` flag |
| 10 | Possible duplicate master record | `GCP-002` Blue Harbor Milling (NL) and `GCP-010` Blue Harbour Milling B.V. (NL) | Not merged (governance decision). Listed here as an open question |
| 11 | Mixed units, commodity-specific factors | BluePeak in BU, LB, BAG, MT; AsterTrade MT, KG, `M/T`; CinderFlow MT, KG, TON | Everything converted to metric tonnes with the governance factors |
| 12 | Unit with no factor | Rice in `BAG` (factor exists only for coffee) | `UOM_NOT_CONVERTIBLE`, not analytics-ready |
| 13 | `TON` in CinderFlow is not a short ton | Header total (MT) equals the plain sum of lines for 37 of 38 deals with TON lines; it never equals the 0.907 conversion | Treated as metric tonne for CinderFlow only, flagged `UOM_INTERPRETED`; one-line switch in the adapter. To confirm with the source owner |
| 14 | Price units differ | `USD/BU`, `USD/BAG`, `USc/LB` (cents), per-MT prices next to KG quantities | `price_per_mt` in contract currency; cents scaled to dollars |
| 15 | Price is not always a full price | BluePeak `pricing_basis` = BASIS: rates around zero, some negative | `price_type` kept; `notional_amount` is null for BASIS |
| 16 | Currency variants, and no FX rates supplied | `US$`, blank, `RMB`; USD, EUR, SGD, CNY contracts | Normalised to ISO; blank inferred from the rate unit and flagged. Amounts stay in contract currency and are never summed across currencies |
| 17 | Mixed date formats | BluePeak `booked_on`: ISO, `DD/MM/YYYY`, three rows `MM/DD/YYYY` | Day-first by default; entry timestamp breaks ties; `DATE_FORMAT_NONSTANDARD` flag |
| 18 | Impossible dates and periods | `2026-02-30`, `31/02/2026`, `1900-01-01`, laycan `20261340`, period `2026-14` | Set to null and flagged, never "repaired" |
| 19 | Delivery period formats | `2026-10`, `Q3-2026`, `Sep-26` | Parsed to first/last day |
| 20 | Missing or implausible measures | Blank quantity (AsterTrade `100044`, BluePeak `100228`, CinderFlow `CF-26-0086`); zero price (AsterTrade `100041`); wheat at 28,648 USD/MT (`CF-26-0119`); 4,500,000 MT on one wheat contract (AsterTrade `100023`); 5 bushels (BluePeak `100218`) | `MISSING_QUANTITY`, `PRICE_OUTLIER`, `QUANTITY_OUTLIER` are errors, so the row is kept but excluded from the mart; `NON_POSITIVE_PRICE` is a warning. Outliers are measured against the commodity median |
| 20a | Trade date that parses but cannot be right | AsterTrade `100086`: trade date 2062-04-23, entered 2026-04-23 | `IMPLAUSIBLE_TRADE_DATE` (warning) when more than 30 days from the entry date. The value is kept as delivered |
| 21 | Header total disagrees with lines | CinderFlow `CF-26-0092`: header 9,000, line 8,100 | `CONTROL_TOTAL_MISMATCH` |
| 22 | Undocumented code values | Side `P` in BluePeak, blank side | `UNKNOWN_SIDE` (error). `B`, `Sell`, `BUY` in a `PURCHASE/SALE` column are mapped |
| 23 | Same deal in two systems | BluePeak `100105` note "mig. AT#100055"; AsterTrade `100055` has the same quantity and price in MT | AsterTrade row marked `superseded_by`, excluded from analytics-ready rows. Assumes the system migrated *to* is the survivor |
| 24 | Intercompany trades booked on both sides | AsterTrade MH-EU sells to `P010` (= Meridian NA) four times; BluePeak MHNA buys from `AC-107` (= Meridian Europe) four times, same dates, quantities and prices | `is_intercompany = true` on both legs so a group view can eliminate them. The legs are not paired automatically |
| 25 | Timestamps in different conventions | AsterTrade no offset; BluePeak `Z`; CinderFlow local time with offset | Stored as UTC. CinderFlow `trade_date` is the local business date |

## Questions I would take to the business / governance team

1. Is CinderFlow `TON` a metric tonne (finding 13)?
2. Is the `AC-103` alias correct (finding 9)? Are `GCP-002` and `GCP-010` the same party (finding 10)?
3. For a migrated contract, which system is authoritative (finding 23)?
4. Are AsterTrade and CinderFlow prices always per metric tonne, and always flat prices?
5. Which FX rate source and rate date (trade date, month-end) should a common reporting currency use?
6. Should `Maize` / `Soya Beans` / `SOY-ML` get aliases (soybean meal exists in the master but has no alias)?
7. Is a trade that disappears from the BluePeak snapshot a deletion, or can snapshots be partial?
