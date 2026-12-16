"""Synthetic upstream feed generator for BillFlow.

Writes four sources into a landing folder laid out exactly like the S3 billing bucket:

    <out>/landing/<source>/<yyyy>/<mm>/<dd>/<source>_<yyyymmdd>_<seq>.<ext>
    <out>/landing/<source>/<yyyy>/<mm>/<dd>/<source>_<yyyymmdd>_<seq>.<ext>.ctl   (control file)

Sources (all data is invented), each with a different completeness mode (how the sender
proves the file is complete, see docs/STEP4_FILE_CONTROL.md):
    fundhouse       csv, daily     fund transactions        SIDECAR  .ctl control file next to each file
    orders          json lines     brokerage orders         NONE     data file only, no evidence at all
    positions       pipe txt       weekly holdings          TRAILER  last record in the file = count + total
    legacy_extract  parquet        monthly fee accruals     MARKER   _SUCCESS marker (we own this producer)

Injected anomalies (on by default, recorded in <out>/_truth/anomalies.json so later steps can be tested):
    duplicate_file   one fundhouse file re-sent under a new name, same bytes          -> file-level dedup (A6)
    resent_records   some orders repeated in the next day's file                       -> record-level dedup (A7)
    late_rows        fundhouse rows whose trade_date is 3-6 days before the file date  -> late data (A8)
    bad_rows         unparseable amount, missing client_id, negative BUY units         -> rescued data / quarantine (A5, B5)
    unknown_client   rows for a client id not in the client master                     -> referential checks (B4)
    schema_drift     orders gain a new `venue` field part-way through the period       -> schema evolution (A4)

Usage:
    python -m generator.generate --start 2026-11-01 --days 30 --out ./data
    python -m generator.generate --no-anomalies
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import random
import shutil
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from pathlib import Path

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
    """Writes a data file plus a control (.ctl) file, and keeps the ground-truth log."""

    def __init__(self, out: Path):
        self.landing = out / "landing"
        self.truth_dir = out / "_truth"
        self.files: list[dict] = []

    def path_for(self, source: str, d: date, seq: int, ext: str) -> Path:
        p = self.landing / source / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}" / f"{source}_{d:%Y%m%d}_{seq:03d}.{ext}"
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def write(self, path: Path, payload: bytes, source: str, business_date: date, records: int, amount: Decimal,
              mode: str = "SIDECAR"):
        path.write_bytes(payload)
        if mode == "SIDECAR":
            self.write_ctl(path, source, business_date, records, amount)
        else:
            self.log(path, source, business_date, records, amount, mode)

    def log(self, path: Path, source: str, business_date: date, records: int, amount: Decimal, mode: str):
        self.files.append({
            "file_name": path.name, "source": source, "business_date": business_date.isoformat(),
            "record_count": records, "control_amount": str(amount),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "completeness_mode": mode, "path": str(path.relative_to(self.landing)),
        })

    def write_marker(self, path: Path, source: str, business_date: date, records: int, amount: Decimal):
        # _SUCCESS marker for a producer we own: written LAST, after the data file is complete.
        # Plain Hadoop markers are empty; ours also carries counts so we can verify content.
        marker = {
            "file_name": path.name, "record_count": records, "control_amount": str(amount),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
        (path.parent / "_SUCCESS").write_text(json.dumps(marker))
        self.log(path, source, business_date, records, amount, "MARKER")

    def write_ctl(self, path: Path, source: str, business_date: date, records: int, amount: Decimal):
        # The control file is how upstream tells us what it SENT. Reconciliation (B6) compares against it.
        ctl = {
            "file_name": path.name,
            "source": source,
            "business_date": business_date.isoformat(),
            "record_count": records,
            "control_amount": str(amount),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        Path(str(path) + ".ctl").write_text(json.dumps(ctl, indent=2))
        self.files.append({**ctl, "completeness_mode": "SIDECAR", "path": str(path.relative_to(self.landing))})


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


def positions_rows(rng, clients, d):
    rows = []
    for c in clients:
        for inst in rng.sample(INSTRUMENTS, k=2):
            qty = rng.randint(10, 50000)
            rows.append({
                "as_of_date": d.isoformat(),
                "client_id": c.client_id,
                "account_number": c.account_number,
                "instrument_id": inst,
                "quantity": str(qty),
                "market_value": str(money(qty * rng.uniform(5, 400))),
                "currency": "USD",
            })
    return rows


def write_pipe(rows) -> bytes:
    cols = list(rows[0].keys())
    lines = ["|".join(cols)] + ["|".join(str(r[c]) for c in cols) for r in rows]
    # Trailer record, as in mainframe-style feeds: TRAILER|record count|total market value.
    lines.append(f"TRAILER|{len(rows)}|{control_amount(rows, 'market_value')}")
    return ("\n".join(lines) + "\n").encode()


def legacy_rows(rng, clients, period_end: date):
    rows = []
    for c in clients:
        aum = money(rng.uniform(1e6, 5e8))
        # monthly accrual = AUM * bps / 10_000 / 12
        fee = money(aum * Decimal(c.fee_bps) / Decimal(10000) / Decimal(12))
        rows.append({
            "accrual_id": f"AC-{period_end:%Y%m}-{c.client_id}",
            "client_id": c.client_id,
            "period_month": period_end.strftime("%Y-%m"),
            "aum": aum,
            "fee_bps": c.fee_bps,
            "fee_amount": fee,
            "updated_at": datetime(period_end.year, period_end.month, period_end.day, 23, 0, tzinfo=timezone.utc),
        })
    return rows


def write_parquet(rows, path: Path) -> bool:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        print("pyarrow not installed: skipping legacy_extract parquet (pip install pyarrow)")
        return False
    schema = pa.schema([
        ("accrual_id", pa.string()), ("client_id", pa.string()), ("period_month", pa.string()),
        ("aum", pa.decimal128(18, 2)), ("fee_bps", pa.int32()), ("fee_amount", pa.decimal128(18, 2)),
        ("updated_at", pa.timestamp("us", tz="UTC")),
    ])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return True


def write_client_master(out: Path, clients: list[Client]):
    ref = out / "reference"
    ref.mkdir(parents=True, exist_ok=True)
    with (ref / "client_master.csv").open("w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["client_id", "client_name", "account_number", "fee_bps"])
        for c in clients:
            w.writerow([c.client_id, c.client_name, c.account_number, c.fee_bps])


def generate(start: date, days: int, out: Path, seed: int = 42, clients_n: int = 25,
             rows_per_day: int = 200, anomalies: bool = True) -> dict:
    rng = random.Random(seed)
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    clients = make_clients(rng, clients_n)
    write_client_master(out, clients)
    w = Writer(out)
    truth = {k: 0 for k in ["late_rows", "bad_rows", "unknown_client", "resent_records"]}
    truth.update({"duplicate_file": None, "schema_drift_from": None})
    truth["completeness_modes"] = {
        "fundhouse": "SIDECAR", "orders": "NONE", "positions": "TRAILER", "legacy_extract": "MARKER",
    }
    drift_from = start + timedelta(days=days // 2) if anomalies else None
    truth["schema_drift_from"] = drift_from.isoformat() if drift_from else None
    carry: list[dict] = []
    dup_done = False

    for k in range(days):
        d = start + timedelta(days=k)
        if d.weekday() < 5:  # business days only for transaction feeds
            fh = fundhouse_rows(rng, clients, d, rows_per_day, anomalies, truth)
            p = w.path_for("fundhouse", d, 1, "csv")
            w.write(p, write_csv(fh), "fundhouse", d, len(fh), control_amount(fh))
            if anomalies and not dup_done and k >= 2:
                # Upstream re-sends the same file with a new sequence number (same bytes).
                dup = w.path_for("fundhouse", d, 2, "csv")
                shutil.copyfile(p, dup)
                w.write_ctl(dup, "fundhouse", d, len(fh), control_amount(fh))
                truth["duplicate_file"] = {"original": p.name, "resent_as": dup.name}
                dup_done = True

            orders, carry = orders_rows(rng, clients, d, rows_per_day // 2, drift_from, anomalies, truth, carry)
            p = w.path_for("orders", d, 1, "json")
            payload = ("\n".join(json.dumps(r) for r in orders) + "\n").encode()  # JSON Lines
            w.write(p, payload, "orders", d, len(orders), control_amount(orders, "commission"), mode="NONE")

        if d.weekday() == 4:  # weekly positions on Fridays
            pos = positions_rows(rng, clients, d)
            p = w.path_for("positions", d, 1, "txt")
            w.write(p, write_pipe(pos), "positions", d, len(pos), control_amount(pos, "market_value"), mode="TRAILER")

        if (d + timedelta(days=1)).month != d.month:  # month end: legacy extract (path 2)
            acc = legacy_rows(rng, clients, d)
            p = w.path_for("legacy_extract", d, 1, "parquet")
            if write_parquet(acc, p):
                w.write_marker(p, "legacy_extract", d, len(acc), control_amount(acc, "fee_amount"))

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
    ap.add_argument("--rows-per-day", default=200, type=int)
    ap.add_argument("--no-anomalies", action="store_true")
    a = ap.parse_args(argv)
    res = generate(a.start, a.days, a.out, a.seed, a.clients, a.rows_per_day, not a.no_anomalies)
    print(f"Wrote {res['files']} files to {a.out}/landing")
    print("Injected anomalies:", json.dumps(res["truth"], indent=2))


if __name__ == "__main__":
    main()
