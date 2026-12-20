"""Data-quality rule catalogue.

A rule never drops a row. It adds its code to the row's dq_flags; severity
decides what that means for consumers:

  ERROR - a core measure or dimension is unusable; the row stays in the
          tables but is_analytics_ready = False so it is excluded from marts.
  WARN  - the row is usable; something about it should be reviewed.

Rows that cannot even be keyed (orphans, missing ids) go to `quarantine`.
"""

RULES = {
    # code: (severity, description)
    "MISSING_QUANTITY":          ("ERROR", "Quantity is missing, non-numeric or not positive"),
    "UNKNOWN_SIDE":              ("ERROR", "Buy/sell indicator is missing or not a known code"),
    "UNKNOWN_STATUS":            ("ERROR", "Lifecycle status is not a known code"),
    "UNMAPPED_COMPANY":          ("ERROR", "Company code has no alias in governance reference data"),
    "UNMAPPED_COMMODITY":        ("ERROR", "Commodity code has no alias in governance reference data"),
    "UOM_NOT_CONVERTIBLE":       ("ERROR", "No conversion factor to metric tonnes for this unit/commodity"),
    "MISSING_CURRENCY":          ("ERROR", "Currency is missing and could not be inferred"),
    "QUANTITY_OUTLIER":          ("ERROR", "Quantity in MT is far from the median for this commodity (likely unit or keying error)"),
    "PRICE_OUTLIER":             ("ERROR", "Price per MT is far from the median for this commodity and currency"),

    "UNMAPPED_COUNTERPARTY":     ("WARN", "Counterparty code has no alias in governance reference data"),
    "COUNTERPARTY_NAME_MISMATCH": ("WARN", "Counterparty name in the source differs from the master name for the mapped id"),
    "INACTIVE_COUNTERPARTY":     ("WARN", "Counterparty is marked INACTIVE in the master"),
    "INVALID_TRADE_DATE":        ("WARN", "Trade date is missing or not a valid calendar date"),
    "IMPLAUSIBLE_TRADE_DATE":    ("WARN", "Trade date is more than 30 days from the date the contract was entered"),
    "DATE_FORMAT_NONSTANDARD":   ("WARN", "Trade date was not in the source's usual format; parsed by best fit"),
    "INVALID_DELIVERY_PERIOD":   ("WARN", "Delivery period is missing or could not be parsed"),
    "DELIVERY_WINDOW_INVERTED":  ("WARN", "Delivery end is before delivery start"),
    "NON_POSITIVE_PRICE":        ("WARN", "Price is zero or negative on a FIXED/HTA contract"),
    "CURRENCY_INFERRED":         ("WARN", "Currency column was empty; taken from the price unit"),
    "CURRENCY_MISMATCH":         ("WARN", "Currency column disagrees with the currency of the price unit"),
    "UOM_INTERPRETED":           ("WARN", "Unit code was interpreted with a source-specific rule (see adapter)"),
    "DUPLICATE_KEY_CONFLICT":    ("WARN", "Same business key delivered with different content; latest kept"),
    "CONTROL_TOTAL_MISMATCH":    ("WARN", "Sum of line quantities does not match the header total"),
    "TIMESTAMP_INCONSISTENT":    ("WARN", "Modified timestamp is earlier than created timestamp"),
    "VERSION_GAP":               ("WARN", "Version history is incomplete (an earlier version was never delivered)"),
    "SUPERSEDED_BY_MIGRATION":   ("WARN", "Contract was migrated to another system; excluded to avoid double counting"),
    "MIGRATION_SOURCE_NOT_FOUND": ("WARN", "Row says it was migrated from a contract that was not found"),
}

ERROR_CODES = {code for code, (severity, _) in RULES.items() if severity == "ERROR"}
