"""In-process inspector: reads a file with plain Python and returns Facts. Topics: A6, B6.

WHEN TO USE
  Small feeds (the registry marks them engine: python) and every unit test. It loads the whole
  file into memory, which is fine for megabytes and wrong for gigabytes. Multi-GB feeds use the
  Spark inspector, which produces the SAME Facts so the verdict logic never changes.

WHAT EACH LAYOUT NEEDS
  delimited, plain         header row names the columns; every row must have as many fields
  delimited, header_footer no column header: first record carries the date, last the count
  json                     JSON lines; the union of keys is the column set
  parquet                  footer carries schema and row count; values are summed from the column
"""
from __future__ import annotations

import csv
import hashlib
import json
from collections import Counter
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

from billflow.contracts import CT_SEQUENCE, MARKER, SIDECAR, Contract
from billflow.control.checks import Claim, Facts


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def business_date_from_path(path: Path) -> date | None:
    """Files land as .../yyyy/mm/dd/file. The folder date is the business date upstream filed it under."""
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


def _period(c: Contract, v) -> str | None:
    """Cut a date or timestamp string down to the grain we compare at: 2026-11-06 or 2026-11."""
    return None if v is None else str(v)[: 7 if c.date_grain == "month" else 10]


def _set_date_range(f: Facts, c: Contract, values) -> None:
    vals = [p for p in (_period(c, v) for v in values) if p]
    if vals:
        f.date_min, f.date_max = min(vals), max(vals)


def _inspect_delimited(path: Path, c: Contract, f: Facts) -> None:
    with path.open(newline="", encoding="utf-8") as fh:
        rows = [r for r in csv.reader(fh, delimiter=c.delimiter) if r]
    header, body = (rows[0], rows[1:]) if rows else ([], [])
    f.columns = tuple(header)
    f.rows = len(body)
    f.malformed_rows = sum(1 for r in body if len(r) != len(header))
    _measure(f, c, header, body)


def _inspect_header_footer(path: Path, c: Contract, f: Facts) -> None:
    """First record = header (carries the date), last record = footer (carries the count)."""
    lines = [ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    hp, fp = c.header_tag + c.delimiter, c.footer_tag + c.delimiter
    h_idx = [i for i, ln in enumerate(lines) if ln.startswith(hp)]
    f_idx = [i for i, ln in enumerate(lines) if ln.startswith(fp)]
    f.header_lines, f.footer_lines = len(h_idx), len(f_idx)
    # Detail records are everything that is not a header or footer record.
    body = [ln.split(c.delimiter) for i, ln in enumerate(lines) if i not in h_idx and i not in f_idx]
    if h_idx == [0]:
        f.header_date = lines[0].split(c.delimiter)[c.header_date_index] if \
            len(lines[0].split(c.delimiter)) > c.header_date_index else None
    if f_idx == [len(lines) - 1] and h_idx == [0]:
        try:
            f.claim = Claim(record_count=int(lines[-1].split(c.delimiter)[c.footer_count_index]), origin="footer")
        except (IndexError, ValueError):
            f.parse_error = "footer record is not parseable"
    f.rows = len(body)
    counts = Counter(len(r) for r in body)
    if counts:
        f.field_count = counts.most_common(1)[0][0]
        f.malformed_rows = sum(n for k, n in counts.items() if k != f.field_count)
    header = list(c.required_columns) if f.field_count == len(c.required_columns) else []
    f.columns = tuple(header)
    _measure(f, c, header, [r for r in body if len(r) == f.field_count])


def _measure(f: Facts, c: Contract, header: list[str], body: list[list[str]]) -> None:
    """Amount total, bad-value rates and date range from positional rows."""
    if c.amount_column and c.amount_column in header:
        i = header.index(c.amount_column)
        f.amount = sum((d for r in body if i < len(r) and (d := _dec(r[i])) is not None), Decimal(0))
    for col, kind in c.type_checks.items():
        if col in header and body:
            i = header.index(col)
            bad = sum(1 for r in body if i < len(r) and r[i] != "" and not _valid_text(kind, r[i]))
            f.bad_value_rates[col] = bad / len(body)
    if c.date_column and c.date_column in header:
        i = header.index(c.date_column)
        _set_date_range(f, c, (r[i] for r in body if i < len(r) and r[i] != ""))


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
    if c.amount_column:
        f.amount = sum((d for o in objs if (d := _dec(o.get(c.amount_column))) is not None), Decimal(0))
    for col, kind in c.type_checks.items():
        vals = [o[col] for o in objs if o.get(col) is not None]
        if vals and objs:
            f.bad_value_rates[col] = sum(1 for v in vals if not _valid_json(kind, v)) / len(objs)
    if c.date_column:
        _set_date_range(f, c, (o.get(c.date_column) for o in objs))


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
        names = set(schema.names)
        wanted = [x for x in (c.amount_column, c.version_column, c.date_column) if x and x in names]
        table = pf.read(columns=wanted) if wanted else None
        if c.amount_column in names:
            total = pc.sum(table.column(c.amount_column)).as_py()
            f.amount = Decimal(total) if total is not None else Decimal(0)
        if c.version_column in names and f.rows:
            mm = pc.min_max(table.column(c.version_column)).as_py()
            f.min_version, f.max_version = mm["min"], mm["max"]
        if c.date_column in names:
            _set_date_range(f, c, table.column(c.date_column).to_pylist())
    except (OSError, ValueError) as e:  # ArrowInvalid is a ValueError
        f.parse_error = f"parquet unreadable: {e}"


def _read_control(path: Path, c: Contract, f: Facts) -> None:
    """Sidecar (.ctl next to the file) or marker (_SUCCESS in the folder). Claims are optional."""
    if c.completeness_mode == SIDECAR:
        ctl = Path(str(path) + ".ctl")
        f.control_present = ctl.exists()
        text = ctl.read_text() if f.control_present else ""
    elif c.completeness_mode in (MARKER, CT_SEQUENCE):
        marker = path.parent / "_SUCCESS"
        f.control_present = marker.exists()
        text = marker.read_text().strip() if f.control_present else ""
    else:
        return
    if not text:
        return  # an empty marker proves completeness only, not content
    try:
        j = json.loads(text)
        f.claim = Claim(
            int(j["record_count"]) if j.get("record_count") is not None else None,
            _dec(j["control_amount"]) if j.get("control_amount") is not None else None,
            j.get("sha256"),
            int(j["from_version"]) if j.get("from_version") is not None else None,
            int(j["to_version"]) if j.get("to_version") is not None else None,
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
            (_inspect_header_footer if c.layout == "header_footer" else _inspect_delimited)(path, c, f)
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
