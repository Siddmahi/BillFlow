"""Pure verdict logic: Facts about a file in, status out. No file or Spark access. Topics: A6, A8, B6, A12.

WHY THIS IS SEPARATE FROM INSPECTION
  Inspection (reading bytes, counting rows) is the expensive, engine-specific part: plain Python
  for small feeds, Spark for multi-GB files. The verdict is cheap, identical for every engine and
  must be unit-testable without any data. So inspectors produce Facts, and evaluate() judges them.

ORDER OF CHECKS (the first failing stage decides the status)
  1 complete    evidence exists and matches: control file, header/footer, marker, hash
  2 date        the delivery belongs to the business date it was filed under
  3 identity    same name with new bytes? identical bytes seen before?
  4 contract    columns, order, types against the versioned contract
  5 counts      record count and control amount against the sender's claim
  6 sequence    change-tracking feeds: this delivery must start where the last one ended
  7 anomaly     row count wildly off the recent median (the only evidence a NONE feed has)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from statistics import median

from billflow.contracts import CT_SEQUENCE, HEADER_FOOTER, MARKER, SIDECAR, Contract

OK = "OK"
AWAITING_CONTROL = "AWAITING_CONTROL"   # evidence not here yet (no .ctl / _SUCCESS): wait, do not release
INCOMPLETE = "INCOMPLETE"               # truncated, corrupt, unreadable or hash differs from the sender's
DATE_MISMATCH = "DATE_MISMATCH"         # content belongs to another business date or period (stale file)
DUPLICATE = "DUPLICATE"                 # same bytes already received under another name
OVERWRITE_HELD = "OVERWRITE_HELD"       # a known delivery now holds different bytes
REPEATED_CONTENT = "REPEATED_CONTENT"   # identical bytes already received for a different business date
SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
COUNT_MISMATCH = "COUNT_MISMATCH"
SEQUENCE_BREAK = "SEQUENCE_BREAK"       # change-tracking window does not chain: a delivery is missing or replayed
ANOMALY = "ANOMALY"                     # volume far from normal: a human looks before billing
SUPERSEDED = "SUPERSEDED"               # replaced by a corrected resend (set by an operator)
RELEASED_MANUAL = "RELEASED_MANUAL"     # an operator accepted it (who, when, why are logged)

TERMINAL = {OK, DUPLICATE, SUPERSEDED, RELEASED_MANUAL}   # not re-evaluated every run
RELEASED = {OK, RELEASED_MANUAL}                          # what silver is allowed to read

STRONG, MEDIUM, WEAK = "STRONG", "MEDIUM", "WEAK"


@dataclass
class Claim:
    """What the sender says it sent. Any field may be absent: evidence varies by feed."""
    record_count: int | None = None
    amount: Decimal | None = None
    sha256: str | None = None
    from_version: int | None = None     # change tracking: exclusive lower bound of the window
    to_version: int | None = None       # change tracking: inclusive upper bound of the window
    origin: str = ""


@dataclass
class Facts:
    """What we measured. Produced by an inspector, judged by evaluate()."""
    path: str
    source: str
    business_date: date | None
    size: int
    sha256: str
    mtime_ms: int
    rows: int | None = None
    amount: Decimal | None = None
    columns: tuple[str, ...] = ()
    column_types: dict = field(default_factory=dict)
    bad_value_rates: dict = field(default_factory=dict)
    malformed_rows: int = 0
    parse_error: str | None = None
    claim: Claim | None = None
    control_present: bool = False      # .ctl for SIDECAR, _SUCCESS for MARKER and CT_SEQUENCE
    delivery_id: str = ""
    # header/footer layout
    header_lines: int = 0
    footer_lines: int = 0
    header_date: str | None = None
    field_count: int | None = None     # fields per detail record (most common)
    # cross-checks against the filing date and the change-tracking window
    date_min: str | None = None
    date_max: str | None = None
    min_version: int | None = None
    max_version: int | None = None


@dataclass
class Result:
    status: str
    reasons: tuple[str, ...] = ()
    evidence_level: str = WEAK
    duplicate_of: str | None = None


@dataclass
class Context:
    """What we already know about this feed. Built from state, not from the file."""
    other_versions: set = field(default_factory=set)   # other content hashes seen for this delivery_id
    earlier_holder: tuple | None = None                # (delivery_id, business_date) of the earliest identical content
    history_rows: list = field(default_factory=list)   # row counts of earlier released files
    prev_to_version: int | None = None                 # end of the last released change-tracking window


def contract_violations(f: Facts, c: Contract) -> list[str]:
    out: list[str] = []
    if c.layout == "header_footer":
        # No column header exists: the contract is the field count plus the declared types.
        if f.field_count is not None and f.field_count != len(c.required_columns):
            out.append(f"detail records have {f.field_count} fields, contract has {len(c.required_columns)}")
    else:
        required, optional = list(c.required_columns), set(c.optional_columns)
        have = list(f.columns)
        missing = [x for x in required if x not in have]
        unexpected = [x for x in have if x not in required and x not in optional]
        if missing:
            out.append(f"missing columns: {', '.join(missing)}")
        if unexpected:
            out.append(f"unapproved columns: {', '.join(unexpected)}")
        if c.fmt in ("delimited", "parquet") and not missing and not unexpected and have != required:
            out.append("column order changed")
    for col, expected in c.parquet_types.items():
        got = f.column_types.get(col)
        if got is not None and got != expected:
            out.append(f"type changed for {col}: expected {expected}, got {got}")
    for col, rate in f.bad_value_rates.items():
        if rate > c.max_bad_value_rate:
            out.append(f"column {col}: {rate:.0%} of values are not valid {c.type_checks[col]} "
                       f"(limit {c.max_bad_value_rate:.0%}), type likely changed")
    return out


def row_anomaly(rows: int, history: list[int], ratio: float = 2.0, min_history: int = 3) -> str | None:
    if len(history) < min_history:
        return None
    m = median(history[-5:])
    if m and (rows < m / ratio or rows > m * ratio):
        return f"{rows} rows vs recent median {m}"
    return None


def _evidence(f: Facts, c: Contract) -> str:
    if f.claim is not None and (f.claim.record_count is not None or f.claim.sha256):
        return STRONG
    if c.completeness_mode in (MARKER, CT_SEQUENCE) and f.control_present:
        return MEDIUM
    return WEAK


def _expected_period(c: Contract, d: date | None) -> str | None:
    if d is None:
        return None
    return d.isoformat()[: 7 if c.date_grain == "month" else 10]


def evaluate(f: Facts, c: Contract, ctx: Context) -> Result:
    ev = _evidence(f, c)

    def res(status, *reasons, dup=None):
        return Result(status, tuple(reasons), ev, dup)

    # 1 complete
    if f.parse_error:
        return res(INCOMPLETE, f.parse_error)
    if f.malformed_rows:
        return res(INCOMPLETE, f"{f.malformed_rows} malformed or unparseable rows, possible truncation")
    mode = c.completeness_mode
    if mode in (SIDECAR, MARKER, CT_SEQUENCE) and not f.control_present:
        what = "control file (.ctl)" if mode == SIDECAR else "_SUCCESS marker"
        return res(AWAITING_CONTROL, f"waiting for {what}")
    if mode == HEADER_FOOTER and (f.header_lines != 1 or f.footer_lines != 1 or f.claim is None):
        return res(INCOMPLETE, f"expected one header and one footer record, found {f.header_lines} and "
                               f"{f.footer_lines}: file may be truncated or damaged")
    if mode == CT_SEQUENCE and (f.claim is None or f.claim.from_version is None or f.claim.to_version is None):
        return res(INCOMPLETE, "marker does not carry the change-version window")
    if f.claim and f.claim.sha256 and f.claim.sha256 != f.sha256:
        return res(INCOMPLETE, "hash differs from the sender's: truncated or corrupted in transit")

    # 2 date: a stale file filed under today's folder
    expected = _expected_period(c, f.business_date)
    if mode == HEADER_FOOTER and f.header_date is not None and f.business_date is not None \
            and f.header_date != f.business_date.isoformat():
        return res(DATE_MISMATCH, f"header date {f.header_date} but filed under {f.business_date}")
    if c.date_column and expected and f.date_min is not None and (f.date_min != expected or f.date_max != expected):
        return res(DATE_MISMATCH, f"{c.date_column} spans {f.date_min}..{f.date_max}, expected {expected}")

    # 3 identity: same bytes (content) and same name (delivery)
    if ctx.other_versions:
        return res(OVERWRITE_HELD, "this delivery was seen before with different content; confirm with upstream")
    if ctx.earlier_holder:
        holder, holder_date = ctx.earlier_holder
        if holder_date == f.business_date:
            return res(DUPLICATE, f"identical bytes already received as {holder}", dup=holder)
        if not c.allow_repeated_content:
            return res(REPEATED_CONTENT,
                       f"identical bytes already received as {holder} for business date {holder_date}",
                       dup=holder)

    # 4 contract
    viol = contract_violations(f, c)
    if viol:
        return res(SCHEMA_VIOLATION, *viol)

    # 5 counts and totals
    if f.claim:
        bad = []
        if f.claim.record_count is not None and f.claim.record_count != f.rows:
            bad.append(f"record count: file has {f.rows}, sender says {f.claim.record_count}")
        if f.claim.amount is not None and f.claim.amount != f.amount:
            bad.append(f"control amount: file sums to {f.amount}, sender says {f.claim.amount}")
        if bad:
            return res(COUNT_MISMATCH, *bad)

    # 6 sequence (change tracking): windows must chain, rows must sit inside the window
    if mode == CT_SEQUENCE:
        frm, to = f.claim.from_version, f.claim.to_version
        if to < frm:
            return res(SEQUENCE_BREAK, f"window ends ({to}) before it starts ({frm})")
        if ctx.prev_to_version is not None and frm != ctx.prev_to_version:
            kind = "gap, a delivery is missing" if frm > ctx.prev_to_version else "overlap, a window was replayed"
            return res(SEQUENCE_BREAK, f"{kind}: previous window ended at {ctx.prev_to_version}, this one starts at {frm}")
        if f.min_version is not None and (f.min_version <= frm or f.max_version > to):
            return res(SEQUENCE_BREAK, f"row versions {f.min_version}..{f.max_version} fall outside window ({frm}, {to}]")

    # 7 anomaly
    if c.anomaly_check:
        why = row_anomaly(f.rows or 0, ctx.history_rows, min_history=c.min_history)
        if why:
            return res(ANOMALY, why)
    return res(OK)
