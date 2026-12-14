"""Per-source ingestion config. One framework, per-source options (topic A1).

Adding a new upstream feed = adding one entry here, not writing a new notebook.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Source:
    name: str                 # folder under the landing root
    fmt: str                  # cloudFiles.format
    glob: str                 # pathGlobFilter: only data files, never .ctl / _SUCCESS
    table: str                # bronze table name
    options: dict = field(default_factory=dict)  # reader options for this format
    business_date_col: str | None = None          # used later for late-data handling (A8)


SOURCES: dict[str, Source] = {
    s.name: s
    for s in [
        Source("fundhouse", "csv", "*.csv", "fundhouse_txn",
               {"header": "true", "encoding": "UTF-8"}, "trade_date"),
        # JSON Lines: one object per line, so multiLine stays false (faster, splittable).
        Source("orders", "json", "*.json", "orders_txn", {"multiLine": "false"}, "order_ts"),
        # Pipe-delimited txt is read with the csv reader and sep="|". Reading it as "text"
        # gives one `value` column you then have to split by hand: a common mistake.
        Source("positions", "csv", "*.txt", "positions_txn", {"header": "true", "sep": "|"}, "as_of_date"),
        Source("legacy_extract", "parquet", "*.parquet", "legacy_txn", {}, "period_month"),
    ]
}


def get_source(name: str) -> Source:
    try:
        return SOURCES[name]
    except KeyError:
        raise ValueError(f"Unknown source '{name}'. Known: {sorted(SOURCES)}") from None
