"""Evaluate every file in the landing zone against its contract. Pure Python, no Spark.

The Databricks job (run_control.py) loads the known manifest rows, calls evaluate_landing,
then persists the returned records. The same function runs in unit tests.

Idempotent by design: files already in a terminal state with the same size and modification
time are skipped; held files are re-evaluated every run, so a corrected contract, a late
control file or an operator release is picked up automatically.
"""
from __future__ import annotations

import fnmatch
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from billflow.contracts import CONTRACTS, Contract
from billflow.control.checks import OK, RELEASED, TERMINAL, Context, evaluate, inspect_file
from billflow.sources import get_source


class KnownState:
    """What the manifest already knows. Built from manifest rows (dicts)."""

    def __init__(self, rows=()):
        self.by_path: dict[str, list[dict]] = defaultdict(list)
        self.hash_to_path: dict[str, str] = {}
        self.history: dict[str, list[int]] = defaultdict(list)
        self.arrived: dict[str, set[date]] = defaultdict(set)
        ordered = sorted(rows, key=lambda r: (r["first_seen_ts"], r["file_path"]))
        for r in ordered:
            self.add(r)

    def add(self, r: dict) -> None:
        self.by_path[r["file_path"]] = [x for x in self.by_path[r["file_path"]] if x["sha256"] != r["sha256"]] + [r]
        if r["status"] != "DUPLICATE":
            self.hash_to_path.setdefault(r["sha256"], r["file_path"])
        if r["business_date"]:
            self.arrived[r["source"]].add(r["business_date"])
        if r["status"] in RELEASED and r["measured_records"] is not None:
            self.history[r["source"]].append(r["measured_records"])

    def lookup(self, path: str, sha: str) -> dict | None:
        return next((x for x in self.by_path.get(path, []) if x["sha256"] == sha), None)


def expected_dates(cadence: str, start: date, end: date) -> list[date]:
    days = (start + timedelta(n) for n in range((end - start).days + 1))
    if cadence == "business_days":
        return [d for d in days if d.weekday() < 5]
    if cadence == "fridays":
        return [d for d in days if d.weekday() == 4]
    if cadence == "month_end":
        return [d for d in days if (d + timedelta(1)).month != d.month]
    raise ValueError(f"unknown cadence {cadence}")


def list_files(root: Path, c: Contract) -> list[Path]:
    glob = get_source(c.source).glob
    base = root / c.source
    if not base.exists():
        return []
    files = [p for p in base.rglob("*") if p.is_file() and fnmatch.fnmatch(p.name, glob)]
    return sorted(files, key=lambda p: (p.parts[-4:-1], p.name))


def _record(f, c: Contract, res, now, run_id, prior: dict | None) -> dict:
    return {
        "file_path": f.path, "sha256": f.sha256, "source": f.source, "file_name": Path(f.path).name,
        "business_date": f.business_date, "size_bytes": f.size, "modified_epoch_ms": f.mtime_ms,
        "completeness_mode": c.completeness_mode, "evidence_level": res.evidence_level,
        "contract_version": c.version,
        "claimed_records": f.claim.record_count if f.claim else None,
        "claimed_amount": f.claim.amount if f.claim else None,
        "measured_records": f.rows, "measured_amount": f.amount,
        "status": res.status, "reason": "; ".join(res.reasons) or None, "duplicate_of": res.duplicate_of,
        "first_seen_ts": prior["first_seen_ts"] if prior else now,
        "last_checked_ts": now, "run_id": run_id,
        "changed": prior is None or (prior["status"], prior["reason"]) != (res.status, "; ".join(res.reasons) or None),
    }


def evaluate_landing(root: Path, known: KnownState, contracts: dict[str, Contract] | None = None,
                     now: datetime | None = None, run_id: str = "local",
                     calendar_from: date | None = None, calendar_to: date | None = None):
    """Returns (records, missing). Records are manifest rows plus a `changed` flag."""
    contracts = contracts or CONTRACTS
    now = now or datetime.now(timezone.utc)
    records: list[dict] = []
    for c in contracts.values():
        for path in list_files(root, c):
            st = path.stat()
            p = path.as_posix()
            prior_rows = known.by_path.get(p, [])
            if any(r["status"] in TERMINAL and r["size_bytes"] == st.st_size
                   and r["modified_epoch_ms"] == int(st.st_mtime * 1000) for r in prior_rows):
                continue  # unchanged and already settled: no re-read, no re-hash
            f = inspect_file(path, c)
            ctx = Context(
                other_hashes_for_path={r["sha256"] for r in prior_rows if r["sha256"] != f.sha256},
                hash_to_path=known.hash_to_path,
                history_rows=known.history[c.source],
            )
            rec = _record(f, c, evaluate(f, c, ctx), now, run_id, known.lookup(p, f.sha256))
            known.add({k: v for k, v in rec.items() if k != "changed"})
            records.append(rec)

    # Expected-file calendar: the failure no per-file check can see is a file that never came.
    arrived = {s: set(d) for s, d in known.arrived.items()}
    all_dates = [d for ds in arrived.values() for d in ds]
    missing = []
    if all_dates:
        lo, hi = calendar_from or min(all_dates), calendar_to or max(all_dates)
        for c in contracts.values():
            for d in expected_dates(c.cadence, lo, hi):
                if d not in arrived.get(c.source, set()):
                    missing.append({"source": c.source, "expected_date": d})
    return records, missing


def released_paths(known: KnownState) -> set[str]:
    return {p for p, rows in known.by_path.items() if any(r["status"] in RELEASED for r in rows)}


__all__ = ["OK", "KnownState", "evaluate_landing", "expected_dates", "list_files", "released_paths"]
