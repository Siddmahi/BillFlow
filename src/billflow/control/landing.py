"""Evaluate every file in the landing zone against its contract. Pure Python, no Spark.

Identities (do not mix them up):
  delivery id   source + path relative to the landing root. Answers "which delivery is this?".
                Location independent, so it survives moving the bucket.
  content id    SHA-256 of the bytes. Answers "have we received exactly these bytes before?".
  version       (delivery id, content id). One delivery can have several versions if overwritten.

State is event-sourced: this module returns EVENTS (immutable facts). Current state is derived
from the latest event per version, so a status change is one append, never a two-table update,
and two overlapping runs cannot corrupt each other. See docs/STEP4_FILE_CONTROL.md.

Duplicate rule is deterministic: among identical bytes from one source, the earliest
(first_seen_ts, delivery_id) is canonical; later ones are DUPLICATE (same business date) or
REPEATED_CONTENT (different business date). reconcile() re-derives this from the whole state,
so a race between runs is repaired by the next run.
"""
from __future__ import annotations

import fnmatch
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from billflow.contracts import CONTRACTS, CT_SEQUENCE, Contract
from billflow.control.checks import (
    DUPLICATE,
    OK,
    RELEASED,
    RELEASED_MANUAL,
    REPEATED_CONTENT,
    SUPERSEDED,
    TERMINAL,
    Context,
    evaluate,
)
from billflow.control.inspect_local import business_date_from_path, inspect_file

OPERATOR_DECIDED = {RELEASED_MANUAL, SUPERSEDED}   # never overridden by an automatic re-check
NOT_CANONICAL = {DUPLICATE, REPEATED_CONTENT}


class KnownState:
    """Current state, built from the latest event per version (ops.file_state)."""

    def __init__(self, rows=()):
        self.by_delivery: dict[str, list[dict]] = defaultdict(list)
        self.by_hash: dict[tuple, list[dict]] = defaultdict(list)
        self.arrived: dict[str, set[date]] = defaultdict(set)
        self.settling: list[dict] = []   # files skipped this run because they were modified too recently
        for r in sorted(rows, key=lambda r: (r["first_seen_ts"], r["delivery_id"])):
            self.add(r)

    def add(self, r: dict) -> None:
        did, sha, key = r["delivery_id"], r["sha256"], (r["source"], r["sha256"])
        self.by_delivery[did] = [x for x in self.by_delivery[did] if x["sha256"] != sha] + [r]
        self.by_hash[key] = [x for x in self.by_hash[key] if x["delivery_id"] != did]
        if r["status"] not in NOT_CANONICAL:
            self.by_hash[key].append(r)
        if r["business_date"]:
            self.arrived[r["source"]].add(r["business_date"])

    def lookup(self, delivery_id: str, sha: str) -> dict | None:
        return next((x for x in self.by_delivery.get(delivery_id, []) if x["sha256"] == sha), None)

    def earlier_holder(self, source: str, sha: str, delivery_id: str, first_seen) -> tuple | None:
        mine = (first_seen, delivery_id)
        earlier = [r for r in self.by_hash.get((source, sha), [])
                   if r["delivery_id"] != delivery_id and (r["first_seen_ts"], r["delivery_id"]) < mine]
        if not earlier:
            return None
        h = min(earlier, key=lambda r: (r["first_seen_ts"], r["delivery_id"]))
        return h["delivery_id"], h["business_date"]

    def history_before(self, source: str, business_date, delivery_id: str, n: int = 5) -> list[int]:
        """Row counts of released files of this source that precede this one chronologically."""
        mine = (business_date or date.min, delivery_id)
        rows = [r for rs in self.by_delivery.values() for r in rs
                if r["source"] == source and r["status"] in RELEASED and r["measured_records"] is not None
                and (r["business_date"] or date.min, r["delivery_id"]) < mine]
        rows.sort(key=lambda r: (r["business_date"] or date.min, r["delivery_id"]))
        return [r["measured_records"] for r in rows][-n:]


    def prev_to_version(self, source: str, business_date, delivery_id: str) -> int | None:
        """End of the last RELEASED change-tracking window before this delivery.

        Only released deliveries count: if the predecessor is itself held, the successor must be
        held too, otherwise a hold would silently let later data skip over a gap.
        """
        mine = (business_date or date.min, delivery_id)
        rows = [r for rs in self.by_delivery.values() for r in rs
                if r["source"] == source and r["status"] in RELEASED and r.get("claimed_to_version") is not None
                and (r["business_date"] or date.min, r["delivery_id"]) < mine]
        if not rows:
            return None
        return max(rows, key=lambda r: (r["business_date"] or date.min, r["delivery_id"]))["claimed_to_version"]


WEEKDAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")


def expected_dates(cadence: str, start: date, end: date) -> list[date]:
    """Which business dates should have a file. The expected-file calendar (A8, D12)."""
    days = [start + timedelta(n) for n in range((end - start).days + 1)]
    if cadence == "daily":
        return days
    if cadence == "business_days":
        return [d for d in days if d.weekday() < 5]
    if cadence.startswith("weekly:"):
        wd = WEEKDAYS.index(cadence.split(":", 1)[1])
        return [d for d in days if d.weekday() == wd]
    if cadence == "month_end":
        return [d for d in days if (d + timedelta(1)).month != d.month]
    raise ValueError(f"unknown cadence {cadence}")


def feed_dir(root: Path, c: Contract) -> Path:
    """Where this feed lands: root / volume / path. Mirrors /Volumes/CATALOG/landing/VOLUME/PATH."""
    return root / c.volume / (c.path or c.source)


# Files that belong next to data files and are handled separately, or that are still being written.
SIDE_FILES = (".ctl", ".tmp", ".part", ".crc")


def list_files(root: Path, c: Contract) -> list[Path]:
    base = feed_dir(root, c)
    if not base.exists():
        return []
    files = [p for p in base.rglob("*") if p.is_file() and fnmatch.fnmatch(p.name, c.glob)]
    return sorted(files, key=lambda p: (p.parts[-4:-1], p.name))


def find_unregistered(root: Path, contracts: dict[str, Contract]) -> list[dict]:
    """Things on the landing zone that no registry entry accounts for.

    UNREGISTERED_FEED  a dated folder under a volume that no feed points at (a new family member,
                       a typo, a new upstream). Never ingested; a human onboards it via a PR.
    UNMATCHED_FILE     a file inside a registered feed's folder that its glob does not match
                       (the sender started compressing to .gz, or changed the extension). Silently
                       ignored by ingestion, so it must be reported or data quietly stops flowing.
    """
    by_dir = {(c.volume, c.path or c.source): c for c in contracts.values()}
    out: dict[tuple, dict] = {}
    for vol in {c.volume for c in contracts.values()}:
        base = root / vol
        if not base.exists():
            continue
        for p in sorted(base.rglob("*")):
            if not p.is_file() or p.name.startswith(("_", ".")) or p.name.endswith(SIDE_FILES):
                continue
            if business_date_from_path(p) is None:
                continue
            feed_path = "/".join(p.parent.relative_to(base).parts[:-3])
            c = by_dir.get((vol, feed_path))
            if c is None:
                top = feed_path.split("/")[0]
                hint = next((x.family for x in contracts.values()
                             if x.family and (x.path or x.source).split("/")[0] == top), None)
                key = ("UNREGISTERED_FEED", vol, feed_path)
                row = out.setdefault(key, {"kind": key[0], "volume": vol, "feed_path": feed_path,
                                           "family_hint": hint, "files": 0, "example": p.name})
            elif not fnmatch.fnmatch(p.name, c.glob):
                key = ("UNMATCHED_FILE", vol, feed_path)
                row = out.setdefault(key, {"kind": key[0], "volume": vol, "feed_path": feed_path,
                                           "family_hint": c.family, "files": 0, "example": p.name})
            else:
                continue
            row["files"] += 1
    return list(out.values())


def _event(fields: dict, now, run_id, event_type="EVALUATED", actor="control") -> dict:
    return {**fields, "event_id": uuid.uuid4().hex, "event_ts": now, "event_type": event_type,
            "actor": actor, "run_id": run_id}


def _record(f, c: Contract, res, now, run_id, prior: dict | None) -> dict:
    reason = "; ".join(res.reasons) or None
    rec = _event({
        "delivery_id": f.delivery_id, "file_path": f.path, "sha256": f.sha256, "source": f.source,
        "file_name": Path(f.path).name, "business_date": f.business_date, "size_bytes": f.size,
        "modified_epoch_ms": f.mtime_ms, "completeness_mode": c.completeness_mode,
        "evidence_level": res.evidence_level, "contract_version": c.version,
        "claimed_records": f.claim.record_count if f.claim else None,
        "claimed_amount": f.claim.amount if f.claim else None,
        "claimed_from_version": f.claim.from_version if f.claim else None,
        "claimed_to_version": f.claim.to_version if f.claim else None,
        "measured_records": f.rows, "measured_amount": f.amount,
        "status": res.status, "reason": reason, "duplicate_of": res.duplicate_of,
        "first_seen_ts": prior["first_seen_ts"] if prior else now,
    }, now, run_id)
    rec["changed"] = prior is None or (prior["status"], prior["reason"]) != (res.status, reason)
    return rec


def reconcile(known: KnownState, contracts: dict[str, Contract], now, run_id) -> list[dict]:
    """Re-derive duplicate ownership from ALL state. Repairs races between overlapping runs.

    Two runs that each saw only one of two identical files may both have released theirs.
    The earliest (first_seen_ts, delivery_id) stays canonical; any later OK copy is demoted.
    Operator decisions (RELEASED_MANUAL) are never touched.
    """
    out = []
    for (source, _sha), holders in list(known.by_hash.items()):
        ordered = sorted(holders, key=lambda r: (r["first_seen_ts"], r["delivery_id"]))
        if len(ordered) < 2:
            continue
        canon = ordered[0]
        for r in ordered[1:]:
            if r["status"] != OK:
                continue
            if canon["business_date"] == r["business_date"]:
                status, why = DUPLICATE, f"reconciled: identical bytes already received as {canon['delivery_id']}"
            elif contracts[source].allow_repeated_content:
                continue
            else:
                status = REPEATED_CONTENT
                why = (f"reconciled: identical bytes already received as {canon['delivery_id']} "
                       f"for business date {canon['business_date']}")
            ev = _event({k: v for k, v in r.items() if k not in ("event_id", "event_ts", "event_type", "actor",
                                                               "run_id", "changed")},
                        now, run_id, "RECONCILED")
            ev.update(status=status, reason=why, duplicate_of=canon["delivery_id"], changed=True)
            known.add(ev)
            out.append(ev)
    return out


def evaluate_landing(root: Path, known: KnownState, contracts: dict[str, Contract] | None = None,
                     now: datetime | None = None, run_id: str = "local",
                     calendar_from: date | None = None, calendar_to: date | None = None,
                     verify_all: bool = False, only: set[str] | None = None, inspector=None,
                     settle_seconds: int = 0):
    """Returns (events, missing). Persist only events with changed=True.

    Default mode skips settled files whose size and modification time are unchanged. That is a
    COST SHORTCUT, not a guarantee: an overwrite that preserves size and mtime is invisible to it.
    verify_all=True re-hashes every file and is the guarantee; schedule it (weekly job).
    """
    contracts = contracts or CONTRACTS
    inspect = inspector or inspect_file          # inspect(path, contract) -> Facts; Spark for large feeds
    now = now or datetime.now(timezone.utc)
    records: list[dict] = []
    for c in contracts.values():
        if only is not None and c.source not in only:
            continue
        for path in list_files(root, c):
            did = path.relative_to(root).as_posix()
            st = path.stat()
            mtime_ms = st.st_mtime_ns // 1_000_000
            prior_rows = known.by_delivery.get(did, [])
            if not verify_all and any(r["status"] in TERMINAL and r["size_bytes"] == st.st_size
                                      and r["modified_epoch_ms"] == mtime_ms for r in prior_rows):
                continue  # settled and metadata unchanged: no re-read, no re-hash
            if settle_seconds and 0 <= now.timestamp() * 1000 - mtime_ms < settle_seconds * 1000:
                # Still being written, or just finished: do not hash or judge a moving target.
                # NO event is written (a fake version row would linger in ops.file_state forever, because
                # state is keyed by content hash). It is remembered in memory, counts as ARRIVED so the
                # calendar does not call it missing, and is picked up on a later run once it is stable.
                known.arrived[c.source].add(business_date_from_path(path))
                known.settling.append({"delivery_id": did, "age_s": int(now.timestamp() - mtime_ms / 1000),
                                       "settle_s": settle_seconds})
                continue
            f = inspect(path, c)
            f.delivery_id = did
            prior = known.lookup(did, f.sha256)
            if prior and prior["status"] in OPERATOR_DECIDED:
                continue  # a human decided; an automatic re-check must not overturn it
            first_seen = prior["first_seen_ts"] if prior else now
            ctx = Context(
                other_versions={r["sha256"] for r in prior_rows if r["sha256"] != f.sha256},
                earlier_holder=known.earlier_holder(c.source, f.sha256, did, first_seen),
                history_rows=known.history_before(c.source, f.business_date, did),
                prev_to_version=(known.prev_to_version(c.source, f.business_date, did)
                                 if c.completeness_mode == CT_SEQUENCE else None),
            )
            rec = _record(f, c, evaluate(f, c, ctx), now, run_id, prior)
            known.add({k: v for k, v in rec.items() if k != "changed"})
            records.append(rec)

    records.extend(reconcile(known, contracts, now, run_id))

    # Expected-file calendar: the failure no per-file check can see is a file that never came.
    arrived = {s: set(d) for s, d in known.arrived.items()}
    all_dates = [d for ds in arrived.values() for d in ds]
    missing = []
    if all_dates:
        lo, hi = calendar_from or min(all_dates), calendar_to or max(all_dates)
        for c in contracts.values():
            if only is not None and c.source not in only:
                continue
            for d in expected_dates(c.cadence, lo, hi):
                if d not in arrived.get(c.source, set()):
                    missing.append({"source": c.source, "expected_date": d})
    return records, missing


def gate_versions(known: KnownState) -> set[tuple]:
    """Reference implementation of ops.v_released_files, as (delivery_id, size_bytes, modified_epoch_ms).

    Bronze rows carry _source_file, _file_size and _file_modified_ts, so silver can join on this
    version identity without hashing rows. A delivery with an unresolved overwritten version is
    blocked entirely, because bytes could be ambiguous if size and mtime ever collide.
    """
    blocked = {d for d, rs in known.by_delivery.items() if any(r["status"] == "OVERWRITE_HELD" for r in rs)}
    return {(r["delivery_id"], r["size_bytes"], r["modified_epoch_ms"])
            for rs in known.by_delivery.values() for r in rs
            if r["status"] in RELEASED and r["delivery_id"] not in blocked}


__all__ = ["KnownState", "evaluate_landing", "expected_dates", "feed_dir", "find_unregistered",
           "gate_versions", "list_files", "reconcile"]
