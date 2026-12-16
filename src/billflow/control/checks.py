"""Pure file checks: no Spark, fully testable locally. Topics: A6, A8, B6, A12.

Order of checks (first failing stage decides the status):
  1 complete    evidence exists and matches (control file / trailer / marker, size, hash)
  2 duplicate   same bytes under another name, or same name with different bytes
  3 contract    columns, order, types against the versioned contract
  4 counts      record count and control amount against the sender's claim
  5 anomaly     row count wildly off the recent median (the only check for NONE sources)
"""
from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from statistics import median

from billflow.contracts import MARKER, SIDECAR, TRAILER, Contract

OK = "OK"
AWAITING_CONTROL = "AWAITING_CONTROL"   # evidence not here yet (no .ctl / _SUCCESS): wait, do not release
INCOMPLETE = "INCOMPLETE"               # truncated, corrupt, unreadable or hash differs from the sender's
DUPLICATE = "DUPLICATE"                 # same bytes already received under another name
OVERWRITE_HELD = "OVERWRITE_HELD"       # a known delivery now holds different bytes
REPEATED_CONTENT = "REPEATED_CONTENT"   # identical bytes already received for a different business date
SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
COUNT_MISMATCH = "COUNT_MISMATCH"
ANOMALY = "ANOMALY"                     # volume far from normal: a human looks before billing
SUPERSEDED = "SUPERSEDED"               # replaced by a corrected resend (set by an operator)
RELEASED_MANUAL = "RELEASED_MANUAL"     # an operator accepted it (who, when, why are logged)

TERMINAL = {OK, DUPLICATE, SUPERSEDED, RELEASED_MANUAL}   # not re-evaluated every run
RELEASED = {OK, RELEASED_MANUAL}                          # what silver is allowed to read

STRONG, MEDIUM, WEAK = "STRONG", "MEDIUM", "WEAK"


@dataclass
class Claim:
    record_count: int | None = None
    amount: Decimal | None = None
    sha256: str | None = None
    origin: str = ""


@dataclass
class Facts:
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
    control_present: bool = False      # .ctl for SIDECAR, _SUCCESS for MARKER
    trailer_present: bool = False
    delivery_id: str = ""


@dataclass
class Result:
    status: str
    reasons: tuple[str, ...] = ()
    evidence_level: str = WEAK
    duplicate_of: str | None = None


@dataclass
class Context:
    other_versions: set = field(default_factory=set)   # other content hashes seen for this delivery_id
    earlier_holder: tuple | None = None                # (delivery_id, business_date) of the earliest identical content
    history_rows: list = field(default_factory=list)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def business_date_from_path(path: Path) -> date | None:
    try:
        y, m, d = path.parts[-4:-1]
        return date(int(y), int(m), int(d))
    except (ValueError, IndexError):
        return None


def _dec(v) -> Decimal | None:
    try:
        d = Decimal(str(v))
    except InvalidOperation:
        return None
    return d if d.is_finite() else None


def _valid_text(kind: str, v: str) -> bool:
    try:
        if kind == "decimal":
            return _dec(v) is not None
        if kind == "int":
            int(v)
        elif kind == "date":
            date.fromisoformat(v)
        else:
            raise ValueError(f"unknown type check '{kind}'")
    except ValueError as e:
        if "unknown type check" in str(e):
            raise
        return False
    return True


def _valid_json(kind: str, v) -> bool:
    if isinstance(v, bool):
        return False
    if kind == "int":
        return isinstance(v, int)
    if kind == "number":
        return isinstance(v, (int, float))
    raise ValueError(f"unknown type check '{kind}'")


def _inspect_delimited(path: Path, c: Contract, f: Facts) -> None:
    with path.open(newline="", encoding="utf-8") as fh:
        rows = [r for r in csv.reader(fh, delimiter=c.delimiter) if r]
    header, body = (rows[0], rows[1:]) if rows else ([], [])
    if c.completeness_mode == TRAILER and body and body[-1][0] == "TRAILER":
        trailer = body.pop()
        f.trailer_present = True
        try:
            f.claim = Claim(int(trailer[1]), Decimal(trailer[2]), None, "trailer")
        except (IndexError, ValueError, InvalidOperation):
            f.parse_error = "trailer record is not parseable"
    f.columns = tuple(header)
    f.rows = len(body)
    f.malformed_rows = sum(1 for r in body if len(r) != len(header))
    if c.amount_column in header:
        i = header.index(c.amount_column)
        f.amount = sum((d for r in body if i < len(r) and (d := _dec(r[i])) is not None), Decimal(0))
    for col, kind in c.type_checks.items():
        if col in header and body:
            i = header.index(col)
            bad = sum(1 for r in body if i < len(r) and r[i] != "" and not _valid_text(kind, r[i]))
            f.bad_value_rates[col] = bad / len(body)


def _inspect_json(path: Path, c: Contract, f: Facts) -> None:
    fields: set[str] = set()
    objs, bad_lines = [], 0
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            o = json.loads(line)
        except json.JSONDecodeError:
            bad_lines += 1
            continue
        if isinstance(o, dict):
            objs.append(o)
            fields.update(o.keys())
        else:
            bad_lines += 1
    f.columns = tuple(sorted(fields))
    f.rows = len(objs) + bad_lines
    f.malformed_rows = bad_lines
    f.amount = sum((d for o in objs if (d := _dec(o.get(c.amount_column))) is not None), Decimal(0))
    for col, kind in c.type_checks.items():
        vals = [o[col] for o in objs if o.get(col) is not None]
        if vals and objs:
            f.bad_value_rates[col] = sum(1 for v in vals if not _valid_json(kind, v)) / len(objs)


def _inspect_parquet(path: Path, c: Contract, f: Facts) -> None:
    try:
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
    except ImportError as e:  # pragma: no cover
        raise RuntimeError("pyarrow is required to inspect parquet files") from e
    try:
        pf = pq.ParquetFile(path)
        schema = pf.schema_arrow
        f.columns = tuple(schema.names)
        f.column_types = {n: str(schema.field(n).type) for n in schema.names}
        f.rows = pf.metadata.num_rows
        if c.amount_column in schema.names:
            total = pc.sum(pf.read(columns=[c.amount_column]).column(c.amount_column)).as_py()
            f.amount = Decimal(total) if total is not None else Decimal(0)
    except (OSError, ValueError) as e:  # ArrowInvalid is a ValueError
        f.parse_error = f"parquet unreadable: {e}"


def _read_control(path: Path, c: Contract, f: Facts) -> None:
    if c.completeness_mode == SIDECAR:
        ctl = Path(str(path) + ".ctl")
        f.control_present = ctl.exists()
        text = ctl.read_text() if f.control_present else ""
    elif c.completeness_mode == MARKER:
        marker = path.parent / "_SUCCESS"
        f.control_present = marker.exists()
        text = marker.read_text().strip() if f.control_present else ""
    else:
        return
    if not text:
        return  # an empty marker: completeness only, no content claim
    try:
        j = json.loads(text)
        f.claim = Claim(
            int(j["record_count"]) if j.get("record_count") is not None else None,
            _dec(j["control_amount"]) if j.get("control_amount") is not None else None,
            j.get("sha256"),
            "sidecar" if c.completeness_mode == SIDECAR else "marker",
        )
    except (ValueError, KeyError, TypeError):
        f.parse_error = "control file is not parseable"


def inspect_file(path: Path, c: Contract) -> Facts:
    st = path.stat()
    f = Facts(path.as_posix(), c.source, business_date_from_path(path), st.st_size,
              sha256_file(path), st.st_mtime_ns // 1_000_000)
    try:
        if c.fmt == "delimited":
            _inspect_delimited(path, c, f)
        elif c.fmt == "json":
            _inspect_json(path, c, f)
        elif c.fmt == "parquet":
            _inspect_parquet(path, c, f)
        else:
            raise ValueError(f"unknown format {c.fmt}")
    except UnicodeDecodeError as e:
        f.parse_error = f"not valid UTF-8: {e.reason}"
    _read_control(path, c, f)
    return f


def contract_violations(f: Facts, c: Contract) -> list[str]:
    out: list[str] = []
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
    if c.completeness_mode == MARKER and f.control_present:
        return MEDIUM
    return WEAK


def evaluate(f: Facts, c: Contract, ctx: Context) -> Result:
    ev = _evidence(f, c)

    def res(status, *reasons, dup=None):
        return Result(status, tuple(reasons), ev, dup)

    # 1 complete
    if f.parse_error:
        return res(INCOMPLETE, f.parse_error)
    if f.malformed_rows:
        return res(INCOMPLETE, f"{f.malformed_rows} malformed or unparseable rows, possible truncation")
    if c.completeness_mode in (SIDECAR, MARKER) and not f.control_present:
        what = "control file (.ctl)" if c.completeness_mode == SIDECAR else "_SUCCESS marker"
        return res(AWAITING_CONTROL, f"waiting for {what}")
    if c.completeness_mode == TRAILER and not f.trailer_present:
        return res(INCOMPLETE, "trailer record missing, file may be truncated")
    if f.claim and f.claim.sha256 and f.claim.sha256 != f.sha256:
        return res(INCOMPLETE, "hash differs from the sender's: truncated or corrupted in transit")
    # 2 content identity (same bytes) and delivery identity (same name, different bytes)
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
    # 3 contract
    viol = contract_violations(f, c)
    if viol:
        return res(SCHEMA_VIOLATION, *viol)
    # 4 counts and totals
    if f.claim:
        bad = []
        if f.claim.record_count is not None and f.claim.record_count != f.rows:
            bad.append(f"record count: file has {f.rows}, sender says {f.claim.record_count}")
        if f.claim.amount is not None and f.claim.amount != f.amount:
            bad.append(f"control amount: file sums to {f.amount}, sender says {f.claim.amount}")
        if bad:
            return res(COUNT_MISMATCH, *bad)
    # 5 anomaly
    why = row_anomaly(f.rows or 0, ctx.history_rows)
    if why:
        return res(ANOMALY, why)
    return res(OK)
