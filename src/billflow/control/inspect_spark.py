"""Spark inspector: measures a LARGE file without ever loading it into the driver. Topics: A6, C1, C2.

It returns the same Facts as inspect_local, so checks.evaluate() (the business rules) is untouched.
That is the whole design: engines differ in HOW they measure, never in WHAT is concluded. A parity
test runs both inspectors over the same generated files and demands identical Facts.

WHAT GOES WHERE (the reasoning to give in an interview)
  driver, constant memory   whole-file SHA-256 streamed in chunks; first and last bytes of a file
                            (header, footer, CSV column header); parquet footer (schema, row count)
  executors, in parallel    every aggregate over rows: count, malformed rows, amount total, bad-value
                            rates, date range, version window. ONE pass over the file, many aggregates.
  not a Spark problem       hashing. SHA-256 is sequential inside one file, so Spark cannot split it.
                            Parallelism comes from fanning out across files and feeds (for_each job
                            tasks), not from inside a hash. Streaming 8 MB chunks keeps memory flat.

KNOWN LIMITS (state them honestly)
  * Delimited rows are split on the delimiter without quote handling. Feeds with quoted delimiters
    need a quote-aware tokenizer; the registry has none today.
  * Bytes that are not valid UTF-8 are replaced by Spark, not rejected as in the local inspector.
  * JSON type checks use a pattern on the raw line, not a full parse of every nested value.
  We tokenise text ourselves instead of using Spark's CSV reader because its corrupt-record column
  was unreliable under column pruning: an aggregate reported 0 bad rows where collect() showed some.
"""
from __future__ import annotations

import csv
import hashlib
import io
from decimal import Decimal
from pathlib import Path

from billflow.contracts import Contract
from billflow.control.checks import Claim, Facts
from billflow.control.inspect_local import (
    _read_control,
    business_date_from_path,
    inspect_file,
)

CHUNK = 8 << 20          # 8 MB: flat memory however big the file is
DEC = "decimal(38,10)"


def sha256_stream(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(CHUNK):
            h.update(chunk)
    return h.hexdigest()


def first_and_last_line(path: Path) -> tuple[str, str]:
    """Header and footer without reading the middle: head bytes and tail bytes only."""
    size = path.stat().st_size
    with path.open("rb") as f:
        head = f.read(min(size, 1 << 16))
        f.seek(max(0, size - (1 << 16)))
        tail = f.read()
    first = head.decode("utf-8", "replace").splitlines()[0] if head.strip() else ""
    lines = [ln for ln in tail.decode("utf-8", "replace").splitlines() if ln.strip()]
    return first, (lines[-1] if lines else "")


class SparkInspector:
    """Callable inspector: inspector(path, contract) -> Facts. Plug into evaluate_landing(inspector=...)."""

    def __init__(self, spark):
        self.spark = spark

    def __call__(self, path: Path, c: Contract) -> Facts:
        if c.engine != "spark":
            return inspect_file(path, c)            # small feeds stay on the cheap in-process path
        st = path.stat()
        f = Facts(path.as_posix(), c.source, business_date_from_path(path), st.st_size,
                  sha256_stream(path), st.st_mtime_ns // 1_000_000)
        try:
            if c.fmt == "delimited":
                (self._header_footer if c.layout == "header_footer" else self._delimited)(path, c, f)
            elif c.fmt == "json":
                self._json(path, c, f)
            elif c.fmt == "parquet":
                self._parquet(path, c, f)
            else:
                raise ValueError(f"unknown format {c.fmt}")
        except Exception as e:  # noqa: BLE001  Spark raises many types; any failure means "cannot read this file"
            f.parse_error = f"unreadable by spark: {type(e).__name__}: {str(e)[:200]}"
        _read_control(path, c, f)
        return f

    # ---- delimited, header row names the columns -------------------------------------------------
    def _delimited(self, path: Path, c: Contract, f: Facts) -> None:
        first, _ = first_and_last_line(path)
        header = next(csv.reader(io.StringIO(first), delimiter=c.delimiter), [])
        f.columns = tuple(header)
        from pyspark.sql import functions as F
        df = self._lines(path).filter(F.col("value") != F.lit(first))     # drop the column-header row
        self._measure(df, c, f, header, expected_fields=len(header))

    # ---- delimited, header and footer records inside the file --------------------------------------
    def _header_footer(self, path: Path, c: Contract, f: Facts) -> None:
        from pyspark.sql import functions as F

        first, last = first_and_last_line(path)
        hp, fp = c.header_tag + c.delimiter, c.footer_tag + c.delimiter
        lines = self._lines(path)
        is_h, is_f = F.col("value").startswith(hp), F.col("value").startswith(fp)
        n = lines.agg(F.sum(is_h.cast("int")).alias("h"), F.sum(is_f.cast("int")).alias("f")).first()
        f.header_lines, f.footer_lines = int(n["h"] or 0), int(n["f"] or 0)
        first_parts, last_parts = first.split(c.delimiter), last.split(c.delimiter)
        if first.startswith(hp) and f.header_lines == 1 and len(first_parts) > c.header_date_index:
            f.header_date = first_parts[c.header_date_index]
        if last.startswith(fp) and first.startswith(hp) and f.header_lines == 1 and f.footer_lines == 1:
            try:
                f.claim = Claim(record_count=int(last_parts[c.footer_count_index]), origin="footer")
            except (IndexError, ValueError):
                f.parse_error = "footer record is not parseable"
        body = lines.filter(~is_h & ~is_f)
        parts = F.split(F.col("value"), _re(c.delimiter), -1)
        sizes = body.groupBy(F.size(parts).alias("k")).count().collect()     # tiny result: one row per field count
        f.rows = sum(r["count"] for r in sizes)
        if sizes:
            f.field_count = max(sizes, key=lambda r: r["count"])["k"]
            f.malformed_rows = sum(r["count"] for r in sizes if r["k"] != f.field_count)
        header = list(c.required_columns) if f.field_count == len(c.required_columns) else []
        f.columns = tuple(header)
        self._measure(body, c, f, header, expected_fields=f.field_count, count_rows=False)

    def _lines(self, path: Path):
        from pyspark.sql import functions as F
        return self.spark.read.text(str(path)).filter(F.trim("value") != "")

    def _measure(self, df, c, f, header, expected_fields, count_rows=True) -> None:
        """One aggregation pass: row count, malformed rows, amount, bad-value rates, date range."""
        from pyspark.sql import functions as F

        parts = F.split(F.col("value"), _re(c.delimiter), -1)
        d = df.select(parts.alias("p"))
        if not count_rows:                                   # header_footer already counted; measure well-formed rows
            d = d.filter(F.size("p") == expected_fields)
        aggs = [F.count(F.lit(1)).alias("n"), F.sum((F.size("p") != expected_fields).cast("int")).alias("mal")]
        idx = {n: i for i, n in enumerate(header)}
        if c.amount_column in idx:
            aggs.append(F.sum(F.expr(f"try_cast(p[{idx[c.amount_column]}] as {DEC})")).alias("amt"))
        for col, kind in c.type_checks.items():
            if col in idx:
                aggs.append(F.sum(_bad(idx[col], kind).cast("int")).alias(f"bad_{col}"))
        if c.date_column in idx:
            i, w = idx[c.date_column], (7 if c.date_grain == "month" else 10)
            ok = F.col("p")[i] != ""
            aggs += [F.min(F.when(ok, F.substring(F.col("p")[i], 1, w))).alias("dmin"),
                     F.max(F.when(ok, F.substring(F.col("p")[i], 1, w))).alias("dmax")]
        r = d.agg(*aggs).first()
        n = int(r["n"] or 0)
        if count_rows:
            f.rows, f.malformed_rows = n, int(r["mal"] or 0)
        if c.amount_column in idx:
            f.amount = r["amt"] if r["amt"] is not None else Decimal(0)
        for col in c.type_checks:
            if col in idx and n:
                f.bad_value_rates[col] = int(r[f"bad_{col}"] or 0) / n
        if c.date_column in idx:
            f.date_min, f.date_max = r["dmin"], r["dmax"]

    # ---- JSON lines -----------------------------------------------------------------------------------
    def _json(self, path: Path, c: Contract, f: Facts) -> None:
        from pyspark.sql import functions as F

        m = F.from_json(F.col("value"), "map<string,string>")      # null when the line is not a JSON object
        df = self._lines(path).select("value", m.alias("m"))
        aggs = [F.count(F.lit(1)).alias("n"), F.sum(F.col("m").isNull().cast("int")).alias("bad")]
        if c.amount_column:
            aggs.append(F.sum(F.expr(f"try_cast(m['{c.amount_column}'] as {DEC})")).alias("amt"))
        for col, kind in c.type_checks.items():
            aggs.append(F.sum(F.col("m").isNotNull().cast("int") * _json_bad(col, kind).cast("int")).alias(f"bad_{col}"))
        if c.date_column:
            w = 7 if c.date_grain == "month" else 10
            v = F.col("m")[c.date_column]
            aggs += [F.min(F.when(v.isNotNull(), F.substring(v, 1, w))).alias("dmin"),
                     F.max(F.when(v.isNotNull(), F.substring(v, 1, w))).alias("dmax")]
        r = df.agg(*aggs).first()
        f.rows, f.malformed_rows = int(r["n"] or 0), int(r["bad"] or 0)
        f.columns = tuple(sorted(
            x[0] for x in df.filter("m is not null").select(F.explode(F.map_keys("m"))).distinct().collect()))
        if c.amount_column:
            f.amount = r["amt"] if r["amt"] is not None else Decimal(0)
        for col in c.type_checks:
            if f.rows:
                f.bad_value_rates[col] = int(r[f"bad_{col}"] or 0) / f.rows
        if c.date_column:
            f.date_min, f.date_max = r["dmin"], r["dmax"]

    # ---- parquet -------------------------------------------------------------------------------------------
    def _parquet(self, path: Path, c: Contract, f: Facts) -> None:
        import pyarrow.parquet as pq
        from pyspark.sql import functions as F
        pf = pq.ParquetFile(path)                      # footer only: schema and row count, no row data read
        schema = pf.schema_arrow
        f.columns = tuple(schema.names)
        f.column_types = {n: str(schema.field(n).type) for n in schema.names}
        f.rows = pf.metadata.num_rows
        names = set(schema.names)
        aggs = []
        if c.amount_column in names:
            aggs.append(F.sum(F.col(c.amount_column).cast(DEC)).alias("amt"))
        if c.version_column in names:
            aggs += [F.min(c.version_column).alias("vmin"), F.max(c.version_column).alias("vmax")]
        if c.date_column in names:
            w = 7 if c.date_grain == "month" else 10
            d = F.substring(F.col(c.date_column).cast("string"), 1, w)
            aggs += [F.min(d).alias("dmin"), F.max(d).alias("dmax")]
        if aggs:
            r = self.spark.read.parquet(str(path)).agg(*aggs).first().asDict()
            if c.amount_column in names:
                f.amount = r["amt"] if r["amt"] is not None else Decimal(0)
            if c.version_column in names and f.rows:
                f.min_version, f.max_version = r["vmin"], r["vmax"]
            if c.date_column in names:
                f.date_min, f.date_max = r["dmin"], r["dmax"]


def _re(delim: str) -> str:
    import re
    return re.escape(delim)


def _bad(i: int, kind: str):
    """True when the value is present but not valid for the declared type."""
    from pyspark.sql import functions as F
    v = F.col("p")[i]
    cast = {"decimal": f"try_cast(p[{i}] as {DEC})", "int": f"try_cast(p[{i}] as bigint)",
            "date": f"try_cast(p[{i}] as date)"}.get(kind)
    if cast is None:
        raise ValueError(f"unknown type check '{kind}'")
    return (v.isNotNull() & (v != "")) & F.expr(cast).isNull()


def _json_bad(col: str, kind: str):
    """Pattern on the raw line: the key exists with a non-null value that is not a bare number."""
    from pyspark.sql import functions as F
    key = f'"{col}"' + r"\s*:\s*"
    present = F.col("value").rlike(key + "(?!null)")
    number = r"-?\d+" if kind == "int" else r"-?\d+(\.\d+)?([eE][+-]?\d+)?"
    ok = F.col("value").rlike(key + number + r"\s*[,}]")
    return present & ~ok


__all__ = ["SparkInspector", "first_and_last_line", "sha256_stream"]
