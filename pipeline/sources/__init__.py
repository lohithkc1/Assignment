"""Source adapters.

Onboarding a new trading system = add one module here and register it below.
An adapter declares
    SYSTEM    - the name used in the governance alias tables
    DATASETS  - {dataset: (file-name regex with the extract date, required columns)}
and implements
    to_canonical(bronze: dict[str, DataFrame]) -> (canonical_df, quarantine_df)

Everything downstream of the adapter (reference resolution, unit conversion,
DQ rules, gold tables) is shared and does not change.
"""
from . import astertrade, bluepeak, cinderflow

ADAPTERS = [astertrade, bluepeak, cinderflow]
