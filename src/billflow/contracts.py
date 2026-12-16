"""Schema and completeness contracts, one per source. Topics: A4, A5, A6, B6.

A contract is the agreement with the upstream team. It lives in git: changing it needs a
pull request, and approving that PR is the business approval for the change.

Strict by design (billing):
  * unapproved new column, removed column, renamed column, changed type -> SCHEMA_VIOLATION
  * file is held, alerted on, and resent upstream; nobody coerces or patches it
To approve a change: edit the contract (e.g. add `venue` to orders optional_columns), bump
`version`, merge, rerun the control job. Held files are re-evaluated against the new contract.
"""
from __future__ import annotations

from dataclasses import dataclass, field

# How the sender proves a file is complete.
SIDECAR = "SIDECAR"   # separate control file next to the data file (counts, amount, hash)
TRAILER = "TRAILER"   # last record inside the file carries count and total
MARKER = "MARKER"     # a marker file (_SUCCESS) appears after the data is complete
NONE = "NONE"         # no evidence: rely on atomic delivery, calendar and statistical checks


@dataclass(frozen=True)
class Contract:
    source: str
    version: str
    completeness_mode: str
    fmt: str                          # delimited | json | parquet
    required_columns: tuple[str, ...]
    amount_column: str                # column summed into the control total
    cadence: str                      # business_days | fridays | month_end (expected-file calendar)
    delimiter: str = ","
    optional_columns: tuple[str, ...] = ()
    # column -> decimal | int | date (text formats) or int | number (json)
    type_checks: dict = field(default_factory=dict)
    # parquet only: column -> exact arrow type string
    parquet_types: dict = field(default_factory=dict)
    # An isolated bad value is a row problem (quarantine in silver). A whole column of bad
    # values means the type changed, which is a file problem. This is the boundary.
    max_bad_value_rate: float = 0.05
    # Identical bytes with the SAME business date are always a re-send (DUPLICATE).
    # Identical bytes with a DIFFERENT business date look like a stale resend and are held
    # (REPEATED_CONTENT), unless this source can legitimately send identical snapshots
    # (for example a zero-activity file). Set True only with business sign-off.
    allow_repeated_content: bool = False


CONTRACTS: dict[str, Contract] = {
    c.source: c
    for c in [
        Contract(
            "fundhouse", "1", SIDECAR, "delimited",
            ("txn_id", "client_id", "account_number", "fund_code", "trade_date", "settle_date",
             "txn_type", "units", "nav", "amount", "currency"),
            "amount", "business_days",
            type_checks={"units": "decimal", "nav": "decimal", "amount": "decimal",
                         "trade_date": "date", "settle_date": "date"},
        ),
        Contract(
            "orders", "1", NONE, "json",
            ("order_id", "client_id", "order_ts", "instrument_id", "side", "quantity", "price",
             "commission", "meta"),
            "commission", "business_days",
            # `venue` is NOT listed: it appears mid-month in the synthetic feed and is unapproved.
            type_checks={"quantity": "int", "price": "number", "commission": "number"},
        ),
        Contract(
            "positions", "1", TRAILER, "delimited",
            ("as_of_date", "client_id", "account_number", "instrument_id", "quantity",
             "market_value", "currency"),
            "market_value", "fridays", delimiter="|",
            type_checks={"as_of_date": "date", "quantity": "int", "market_value": "decimal"},
        ),
        Contract(
            "legacy_extract", "1", MARKER, "parquet",
            ("accrual_id", "client_id", "period_month", "aum", "fee_bps", "fee_amount", "updated_at"),
            "fee_amount", "month_end",
            parquet_types={
                "accrual_id": "string", "client_id": "string", "period_month": "string",
                "aum": "decimal128(18, 2)", "fee_bps": "int32", "fee_amount": "decimal128(18, 2)",
                "updated_at": "timestamp[us, tz=UTC]",
            },
        ),
    ]
}
