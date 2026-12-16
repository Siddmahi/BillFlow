"""Feed contract model. One Contract per feed, built from the registry (feeds/registry.yml).

A contract is the agreement with the upstream team plus the operational facts the platform
needs about that feed. It lives in git: changing it needs a pull request, and approving that PR
is the business approval for the change. Topics: A1, A4, A5, A6, B6.

Strict by design (billing):
  * unapproved new column, removed column, renamed column, changed type -> SCHEMA_VIOLATION
  * file is held, alerted on, and resent upstream; nobody coerces or patches it
To approve a change: edit the feed in the registry (e.g. add `venue` to optional_columns),
bump `version`, merge, rerun the control job. Held files are re-evaluated against the new contract.
"""
from __future__ import annotations

from dataclasses import dataclass, field

# How the sender proves a file is complete (see docs/STEP4_FILE_CONTROL.md).
SIDECAR = "SIDECAR"               # separate control file next to the data file (counts, amount, hash)
HEADER_FOOTER = "HEADER_FOOTER"   # first record carries the business date, last record the count
MARKER = "MARKER"                 # a marker file (_SUCCESS) appears after the data is complete
CT_SEQUENCE = "CT_SEQUENCE"       # change-tracking extract: marker carries from/to versions, deliveries must chain
NONE = "NONE"                     # no evidence: delivery contract, calendar and statistical checks
MODES = (SIDECAR, HEADER_FOOTER, MARKER, CT_SEQUENCE, NONE)

FORMATS = ("delimited", "json", "parquet")
VOLUME_KINDS = ("managed", "external")   # managed volume, or external volume over an S3 external location
SIZE_CLASSES = ("small", "large")


@dataclass(frozen=True)
class Contract:
    source: str                        # feed name, unique
    version: str
    completeness_mode: str
    fmt: str                           # delimited | json | parquet
    required_columns: tuple[str, ...]
    cadence: str                       # business_days | daily | weekly:FRI | month_end
    amount_column: str | None = None   # column summed into the control total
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

    # ---- registry fields ----
    family: str | None = None          # feeds that share a template (posfeed_1, posfeed_2, ...)
    volume: str = "files"              # Unity Catalog volume under the landing schema
    volume_kind: str = "managed"       # managed | external
    path: str = ""                     # folder under the volume (default: the feed name)
    glob: str = "*"                    # which files are data files (never .ctl, _SUCCESS, .tmp)
    table: str = ""                    # bronze table (family members may share one)
    layout: str = "plain"              # plain | header_footer (text only)
    header_tag: str = "H"
    footer_tag: str = "T"
    header_date_index: int = 1         # header_footer: field holding the business date
    footer_count_index: int = 1        # header_footer: field holding the detail record count
    size_class: str = "small"          # small | large
    typical_mb: int = 1
    max_mb: int = 100
    engine: str = "python"             # inspection engine: python (small) | spark (large)
    anomaly_check: bool = True         # volume sanity check; off for feeds whose volume legitimately varies
    min_history: int = 3               # files of history before the volume check applies
    date_column: str | None = None     # in-file business date or period column to cross-check
    date_grain: str = "day"            # day | month
    version_column: str | None = None  # CT_SEQUENCE: per-row change version column
    discovery: str = "listing"         # Auto Loader file discovery: listing | file_events
    synthetic: dict = field(default_factory=dict)   # hints for the synthetic generator
    description: str = ""

    @property
    def folder(self) -> str:
        """Location relative to the landing schema: volume name + feed path."""
        return f"{self.volume}/{self.path or self.source}"


def __getattr__(name):
    # CONTRACTS is built lazily from the registry (registry.py imports this module).
    if name == "CONTRACTS":
        from billflow.registry import load_registry

        return load_registry()
    raise AttributeError(name)
