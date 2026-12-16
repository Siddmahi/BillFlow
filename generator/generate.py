"""Synthetic upstream feed generator for BillFlow, driven by the feed registry.

Every feed in src/billflow/feeds/registry.yml is generated with the shape and the evidence its
contract declares, laid out like the landing volumes:

    <out>/landing/<volume>/<feed path>/<yyyy>/<mm>/<dd>/<feed>_<yyyymmdd>_<seq>.<ext>

How each completeness mode looks on disk (docs/STEP4_FILE_CONTROL.md):
    SIDECAR        a .ctl JSON next to every data file (count, amount, sha256)
    HEADER_FOOTER  first line  H|<business date>|<feed>   last line  T|<detail count>
    MARKER         a _SUCCESS marker written last, carrying count, amount, sha256
    CT_SEQUENCE    _SUCCESS also carries from_version / to_version; windows must chain
    NONE           the data file and nothing else

Planted problems (on by default, ground truth in <out>/_truth/anomalies.json):
    duplicate_file     a fundhouse file re-sent under a new name, same bytes
    resent_records     some orders repeated in the next day's file
    late_rows          fundhouse rows dated 3-6 days before the file date
    bad_rows           unparseable amount, missing client_id, negative BUY units
    unknown_client     rows for a client id not in the client master
    schema_drift       orders gain a `venue` field part-way through the period
    stale_header       one posfeed_2 file whose header date is the previous day
    unregistered_feed  files for posfeed_6, which the registry does not list
    unmatched_file     posfeed_3 delivered as .txt.gz one day, which its glob ignores
    ct_gap             one legacy_acct_master delivery never sent, but its versions were consumed

Usage:
    pip install -e .            # the generator reads the registry from the billflow package
    python -m generator.generate --start 2026-11-01 --days 30 --out ./data
    python -m generator.generate --scale 50     # 50x more rows per file, for performance labs
    python -m generator.generate --no-anomalies
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import hashlib
import io
import json
import random
import shutil
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from billflow.contracts import Contract
from billflow.control.landing import expected_dates
from billflow.registry import load_registry

FUNDS = ["GRW01", "INC02", "BAL03", "IDX04", "BND05", "EMK06"]
INSTRUMENTS = ["EQ-ALPHA", "EQ-BRAVO", "EQ-CHARLIE", "ETF-DELTA", "BD-ECHO", "BD-FOXTROT"]
CHANNELS = ["WEB", "API", "ADVISOR"]
VENUES = ["XNAS", "XNYS", "ARCX"]
FIRST = ["Aster", "Birch", "Cedar", "Delta", "Elm", "Fjord", "Garnet", "Harbor", "Iris", "Juniper"]
LAST = ["Capital", "Partners", "Holdings", "Trust", "Advisors", "Group"]
UNKNOWN_CLIENT = "C9999"
CENT = Decimal("0.01")


@dataclass(frozen=True)
class Client:
    client_id: str
    client_name: str
    account_number: str
    fee_bps: int  # annual fee in basis points, used by legacy accruals


def money(x: float | Decimal) -> Decimal:
    return Decimal(str(x)).quantize(CENT, rounding=ROUND_HALF_EVEN)


def make_clients(rng: random.Random, n: int) -> list[Client]:
    clients = []
    for i in range(1, n + 1):
        name = f"{rng.choice(FIRST)} {rng.choice(LAST)} {i:03d}"
        acct = "".join(rng.choice("0123456789") for _ in range(10))
        clients.append(Client(f"C{i:04d}", name, acct, rng.choice([25, 35, 50, 75, 100])))
    return clients


class Writer:
    """Writes data files with the evidence each feed's contract declares, and keeps the ground truth."""

    def __init__(self, out: Path):
        self.landing = out / "landing"
        self.truth_dir = out / "_truth"
        self.files: list[dict] = []

    def path_for(self, c: Contract, d: date, seq: int, ext: str, name: str | None = None) -> Path:
        folder = self.landing / c.volume / (c.path or c.source)
        p = folder / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}" / (name or f"{c.source}_{d:%Y%m%d}_{seq:03d}.{ext}")
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def _claim(self, path: Path, d: date, records: int, amount: Decimal, **extra) -> dict:
        return {"file_name": path.name, "business_date": d.isoformat(), "record_count": records,
                "control_amount": str(amount), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), **extra}

    def log(self, c: Contract, path: Path, claim: dict):
        self.files.append({**claim, "source": c.source, "completeness_mode": c.completeness_mode,
                           "path": str(path.relative_to(self.landing))})

    def write(self, c: Contract, path: Path, payload: bytes, d: date, records: int, amount: Decimal, **extra):
        """Write the data file, then the evidence its completeness mode calls for (always LAST)."""
        path.write_bytes(payload)
        claim = self._claim(path, d, records, amount, **extra)
        if c.completeness_mode == "SIDECAR":
            # The control file is how upstream tells us what it SENT. Reconciliation (B6) compares against it.
            Path(str(path) + ".ctl").write_text(json.dumps(
                {**claim, "source": c.source, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds")},
                indent=2))
        elif c.completeness_mode in ("MARKER", "CT_SEQUENCE"):
            # A marker written last. Plain Hadoop markers are empty; producers we own also add counts.
            (path.parent / "_SUCCESS").write_text(json.dumps(claim))
        # HEADER_FOOTER: the evidence is inside the file. NONE: there is none.
        self.log(c, path, claim)
        return claim


def fundhouse_rows(rng, clients, d, n, anomalies, truth):
    rows = []
    for i in range(n):
        c = rng.choice(clients)
        trade_date = d
        if anomalies and rng.random() < 0.03:
            trade_date = d - timedelta(days=rng.randint(3, 6))
            truth["late_rows"] += 1
        txn_type = rng.choices(["BUY", "SELL", "DIV"], weights=[6, 3, 1])[0]
        units = money(rng.uniform(1, 500))
        nav = money(rng.uniform(10, 250))
        amount = money(units * nav)
        rows.append({
            "txn_id": f"FH-{d:%Y%m%d}-{i:05d}",
            "client_id": c.client_id,
            "account_number": c.account_number,
            "fund_code": rng.choice(FUNDS),
            "trade_date": trade_date.isoformat(),
            "settle_date": (trade_date + timedelta(days=2)).isoformat(),
            "txn_type": txn_type,
            "units": str(units),
            "nav": str(nav),
            "amount": str(amount),
            "currency": "USD",
        })
    if anomalies and rows:
        r = rng.choice(rows); r["amount"] = "N/A"; truth["bad_rows"] += 1
        r = rng.choice(rows); r["client_id"] = ""; truth["bad_rows"] += 1
        buys = [x for x in rows if x["txn_type"] == "BUY" and x["amount"] != "N/A"]
        if buys:
            r = rng.choice(buys); r["units"] = "-" + r["units"]; truth["bad_rows"] += 1
        if rng.random() < 0.3:
            r = rng.choice(rows); r["client_id"] = UNKNOWN_CLIENT; truth["unknown_client"] += 1
    return rows


def control_amount(rows, key="amount") -> Decimal:
    total = Decimal(0)
    for r in rows:
        try:
            total += Decimal(str(r[key]))
        except InvalidOperation:
            continue  # bad values count in record_count but not in the amount, like a real upstream
    return money(total)


def write_csv(rows) -> bytes:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0].keys()), lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue().encode()


def orders_rows(rng, clients, d, n, drift_from, anomalies, truth, carry):
    rows = []
    for i in range(n):
        c = rng.choice(clients)
        qty = rng.randint(1, 2000)
        price = money(rng.uniform(5, 400))
        notional = money(qty * price)
        row = {
            "order_id": f"OR-{d:%Y%m%d}-{i:05d}",
            "client_id": c.client_id,
            "order_ts": f"{d.isoformat()}T{rng.randint(13, 20):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}Z",
            "instrument_id": rng.choice(INSTRUMENTS),
            "side": rng.choice(["B", "S"]),
            "quantity": qty,
            "price": float(price),
            "commission": float(money(notional * Decimal("0.0008"))),
            "meta": {"channel": rng.choice(CHANNELS), "source_system": "OMS-SIM"},
        }
        if anomalies and drift_from is not None and d >= drift_from:
            row["venue"] = rng.choice(VENUES)  # new column appears mid-period
        rows.append(row)
    if anomalies and carry:
        rows.extend(carry)  # re-sent from yesterday: same order_id, same content
        truth["resent_records"] += len(carry)
    new_carry = rng.sample(rows[:n], k=min(3, n)) if anomalies else []
    return rows, new_carry



def opsmonthly_rows(rng, d: date, n: int) -> list[dict]:
    centers = ["OPS-NYC", "OPS-LDN", "OPS-SIN", "OPS-MUM"]
    return [{"period": d.strftime("%Y-%m"), "cost_center": rng.choice(centers), "item": f"ADJ-{i:04d}",
             "amount": float(money(rng.uniform(-5000, 25000)))} for i in range(n)]


def posfeed_file(rng, clients, c: Contract, d: date, n: int, header_date: date) -> tuple[bytes, int, Decimal]:
    """Header, detail records, footer. Detail columns follow the contract; positional, no column header."""
    delim = c.delimiter
    lines = [delim.join([c.header_tag, header_date.isoformat(), c.source.upper()])]
    total = Decimal(0)
    for _ in range(n):
        cl = rng.choice(clients)
        qty = rng.randint(10, 50000)
        mv = money(qty * rng.uniform(5, 400))
        total += mv
        lines.append(delim.join([cl.client_id, cl.account_number, rng.choice(INSTRUMENTS), str(qty), str(mv), "USD"]))
    lines.append(delim.join([c.footer_tag, str(n)]))
    return ("\n".join(lines) + "\n").encode(), n, money(total)


class ChangeTracker:
    """Database-wide change-tracking version, advanced by every extract window (like CHANGE_TRACKING_CURRENT_VERSION)."""

    def __init__(self, start: int = 1000):
        self.last_to: dict[str, int] = {}
        self.start = start

    def next_window(self, rng, table: str) -> tuple[int, int]:
        frm = self.last_to.get(table, self.start)
        to = frm + rng.randint(5, 60)
        self.last_to[table] = to
        return frm, to


def ct_rows(rng, clients, frm: int, to: int, n: int, d: date) -> list[dict]:
    n = min(n, to - frm)
    rows = []
    for i in range(n):
        rows.append({
            "row_id": f"R-{d:%Y%m%d}-{i:05d}", "client_id": rng.choice(clients).client_id, "attr": rng.choice(["A", "B", "C"]),
            "amount": money(rng.uniform(1, 9999)), "op": rng.choice(["I", "U", "U", "D"]),
            "sys_change_version": rng.randint(frm + 1, to),   # versions fall INSIDE the window (from, to]
            "updated_at": datetime(d.year, d.month, d.day, 22, 0, tzinfo=timezone.utc),
        })
    return rows


def write_ct_parquet(rows: list[dict], path: Path, c: Contract) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([
        ("row_id", pa.string()), ("client_id", pa.string()), ("attr", pa.string()),
        ("amount", pa.decimal128(18, 2)), ("op", pa.string()), ("sys_change_version", pa.int64()),
        ("updated_at", pa.timestamp("us", tz="UTC")),
    ])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def write_client_master(out: Path, clients: list[Client]):
    ref = out / "reference"
    ref.mkdir(parents=True, exist_ok=True)
    with (ref / "client_master.csv").open("w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["client_id", "client_name", "account_number", "fee_bps"])
        for c in clients:
            w.writerow([c.client_id, c.client_name, c.account_number, c.fee_bps])


def generate(start: date, days: int, out: Path, seed: int = 42, clients_n: int = 25,
             scale: float = 1.0, anomalies: bool = True) -> dict:
    rng = random.Random(seed)
    feeds = load_registry()
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    clients = make_clients(rng, clients_n)
    write_client_master(out, clients)
    w = Writer(out)
    truth = {k: 0 for k in ["late_rows", "bad_rows", "unknown_client", "resent_records"]}
    truth.update({"duplicate_file": None, "schema_drift_from": None, "stale_header": None,
                  "unregistered_feed": None, "unmatched_file": None, "ct_gap": None})
    truth["completeness_modes"] = {n: c.completeness_mode for n, c in feeds.items()}
    drift_from = start + timedelta(days=days // 2) if anomalies else None
    truth["schema_drift_from"] = drift_from.isoformat() if drift_from else None
    carry: dict[str, list[dict]] = {}
    ct = ChangeTracker()
    planted: set[str] = set()

    def rows_for(c: Contract) -> int:
        return max(5, int(c.synthetic.get("rows", 50) * scale))

    for k in range(days):
        d = start + timedelta(days=k)
        # Planted dates: a quarter of the way in, so every feed has history before and after.
        plant_day = start + timedelta(days=max(3, days // 4))
        for c in feeds.values():
            if d not in expected_dates(c.cadence, d, d):
                continue
            kind = c.synthetic.get("kind")
            n = rows_for(c)

            if kind == "fundhouse":
                fh = fundhouse_rows(rng, clients, d, n, anomalies and c.source == "fundhouse", truth)
                p = w.path_for(c, d, 1, "csv")
                w.write(c, p, write_csv(fh), d, len(fh), control_amount(fh))
                if anomalies and c.source == "fundhouse" and "dup" not in planted and d >= plant_day:
                    # Upstream re-sends the same file with a new sequence number (same bytes).
                    dup = w.path_for(c, d, 2, "csv")
                    shutil.copyfile(p, dup)
                    w.write(c, dup, p.read_bytes(), d, len(fh), control_amount(fh))
                    truth["duplicate_file"] = {"original": p.name, "resent_as": dup.name}
                    planted.add("dup")

            elif kind == "orders":
                rows, carry[c.source] = orders_rows(rng, clients, d, n, drift_from, anomalies, truth,
                                                    carry.get(c.source, []))
                p = w.path_for(c, d, 1, "json")
                w.write(c, p, ("\n".join(json.dumps(r) for r in rows) + "\n").encode(), d, len(rows),
                        control_amount(rows, "commission"))

            elif kind == "opsmonthly":
                rows = opsmonthly_rows(rng, d, n)
                p = w.path_for(c, d, 1, "json")
                w.write(c, p, ("\n".join(json.dumps(r) for r in rows) + "\n").encode(), d, len(rows),
                        control_amount(rows))

            elif kind == "posfeed":
                header_date = d
                if anomalies and c.source == "posfeed_2" and "stale" not in planted and d >= plant_day:
                    header_date = d - timedelta(days=1)       # yesterday's file filed under today
                    truth["stale_header"] = {"feed": c.source, "business_date": d.isoformat()}
                    planted.add("stale")
                if anomalies and c.source == "posfeed_3" and "gz" not in planted and d >= plant_day:
                    gz = w.path_for(c, d, 1, "txt.gz")         # compressed: the *.txt glob will not match
                    gz.write_bytes(b"\x1f\x8b not really gzip, the point is the extension")
                    truth["unmatched_file"] = {"feed": c.source, "file": gz.name}
                    planted.add("gz")
                    continue
                payload, cnt, amt = posfeed_file(rng, clients, c, d, n, header_date)
                p = w.path_for(c, d, 1, "txt")
                w.write(c, p, payload, d, cnt, amt)
                if anomalies and "unreg" not in planted and c.source == "posfeed_5" and d >= plant_day:
                    # Member 6 appears upstream but nobody registered it.
                    ghost = dataclasses.replace(c, source="posfeed_6", path="posfeed/posfeed_6")
                    payload, cnt, amt = posfeed_file(rng, clients, ghost, d, n, d)
                    w.path_for(ghost, d, 1, "txt").write_bytes(payload)
                    truth["unregistered_feed"] = {"feed": "posfeed_6", "business_date": d.isoformat()}
                    planted.add("unreg")

            elif kind == "ct_parquet":
                frm, to = ct.next_window(rng, c.source)
                if anomalies and c.source == "legacy_acct_master" and "gap" not in planted and d >= plant_day:
                    truth["ct_gap"] = {"feed": c.source, "skipped_business_date": d.isoformat(),
                                       "window": [frm, to]}
                    planted.add("gap")
                    continue      # the extract for this window was never delivered
                rows = ct_rows(rng, clients, frm, to, n, d)
                p = w.path_for(c, d, 1, "parquet")
                write_ct_parquet(rows, p, c)
                w.write(c, p, p.read_bytes(), d, len(rows), control_amount(rows), from_version=frm, to_version=to)

    w.truth_dir.mkdir(parents=True, exist_ok=True)
    (w.truth_dir / "anomalies.json").write_text(json.dumps(truth, indent=2))
    (w.truth_dir / "files.json").write_text(json.dumps(w.files, indent=2))
    return {"files": len(w.files), "truth": truth}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", default="2026-11-01", type=date.fromisoformat)
    ap.add_argument("--days", default=30, type=int)
    ap.add_argument("--out", default="data", type=Path)
    ap.add_argument("--seed", default=42, type=int)
    ap.add_argument("--clients", default=25, type=int)
    ap.add_argument("--scale", default=1.0, type=float, help="multiplies rows per file (performance labs)")
    ap.add_argument("--no-anomalies", action="store_true")
    a = ap.parse_args(argv)
    res = generate(a.start, a.days, a.out, a.seed, a.clients, a.scale, not a.no_anomalies)
    print(f"Wrote {res['files']} files to {a.out}/landing")
    print("Injected anomalies:", json.dumps(res["truth"], indent=2))


if __name__ == "__main__":
    main()
