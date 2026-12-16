"""Bronze reader config, DERIVED from the feed registry (feeds/registry.yml). Topic A1.

There is no hand-written list of sources here any more. Adding a feed = adding one registry
entry; this module turns the contract into Auto Loader options. Why derive instead of keeping
a second list: two lists drift apart (a feed gets ingested but never controlled, or the reverse).
One registry = one source of truth for ingestion, control, generator and tests.

Format mapping (the interview-relevant part):
  delimited, plain          -> cloudFiles csv, header=true, sep from the contract
  delimited, header_footer  -> cloudFiles `text`: one row per line in column `value`.
                               The H/T lines and the detail lines are all kept (bronze is lossless);
                               silver drops H/T and splits the detail. Reading it as csv would
                               mis-parse the footer (different field count) and silently corrupt rows.
  json                      -> cloudFiles json, multiLine=false (JSON Lines, splittable)
  parquet                   -> cloudFiles parquet (schema is in the file footer)
"""
from __future__ import annotations

from dataclasses import dataclass, field

from billflow.contracts import Contract
from billflow.registry import load_registry


@dataclass(frozen=True)
class Source:
    name: str            # feed name (also the checkpoint folder: one stream per feed)
    fmt: str             # cloudFiles.format
    glob: str            # pathGlobFilter: data files only, never .ctl / _SUCCESS
    table: str           # bronze table (families may share one: posfeed_1..n -> posfeed)
    volume: str          # landing volume name
    path: str            # folder inside the volume
    options: dict = field(default_factory=dict)
    business_date_col: str | None = None
    schema_checked: bool = True   # False for `text`: no columns to evolve or rescue
    use_file_events: bool = False  # discovery: file_events (S3/external) vs listing


def from_contract(c: Contract) -> Source:
    if c.fmt == "delimited" and c.layout == "header_footer":
        fmt, options, checked = "text", {}, False
    elif c.fmt == "delimited":
        fmt, options, checked = "csv", {"header": "true", "sep": c.delimiter, "encoding": "UTF-8"}, True
    elif c.fmt == "json":
        # JSON Lines: one object per line, so multiLine stays false (faster, splittable).
        fmt, options, checked = "json", {"multiLine": "false"}, True
    else:
        fmt, options, checked = "parquet", {}, True
    return Source(
        name=c.source, fmt=fmt, glob=c.glob, table=c.table, volume=c.volume, path=c.path,
        options=options, business_date_col=c.date_column, schema_checked=checked,
        use_file_events=c.discovery == "file_events",
    )


def all_sources() -> dict[str, Source]:
    return {n: from_contract(c) for n, c in load_registry().items()}


def get_source(name: str) -> Source:
    try:
        return all_sources()[name]
    except KeyError:
        raise ValueError(f"Unknown source '{name}'. Known: {sorted(all_sources())}") from None
