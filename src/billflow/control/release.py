"""Operator decisions as events. One append = one atomic Delta commit, so there is no second
table that can disagree. Guards: a reason is mandatory, and only unsettled files can be decided.

    python release.py --catalog billflow_dev --delivery-id fundhouse/2026/11/05/fundhouse_20261105_001.csv \
        --sha256 HASH --actor siddmahi --reason "Upstream confirmed the count in the control file was wrong"
    add --supersede to reject a version instead (a corrected resend replaces it)
"""
from __future__ import annotations

import argparse
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path


def _bootstrap_path(argv: list[str]) -> None:
    if "--src-path" in argv:
        sys.path.insert(0, argv[argv.index("--src-path") + 1])
    elif "__file__" in globals():
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


_bootstrap_path(sys.argv)

from billflow.control.checks import RELEASED_MANUAL, SUPERSEDED, TERMINAL


def make_release_event(row: dict, actor: str, reason: str, now: datetime, new_status: str = RELEASED_MANUAL) -> dict:
    if not actor or not actor.strip():
        raise ValueError("actor is required")
    if not reason or not reason.strip():
        raise ValueError("reason is required: the event is the audit trail")
    if new_status not in (RELEASED_MANUAL, SUPERSEDED):
        raise ValueError(f"operators may only set {RELEASED_MANUAL} or {SUPERSEDED}")
    if row["status"] in TERMINAL:
        raise ValueError(f"file is already settled ({row['status']}); nothing to decide")
    ev = {k: v for k, v in row.items() if k != "changed"}
    ev.update(event_id=uuid.uuid4().hex, event_ts=now, event_type="MANUAL", actor=actor.strip(),
              status=new_status, reason=f"{row['status']} -> {new_status} by {actor.strip()}: {reason.strip()}")
    return ev


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--delivery-id", required=True)
    ap.add_argument("--sha256", required=True)
    ap.add_argument("--actor", required=True)
    ap.add_argument("--reason", required=True)
    ap.add_argument("--supersede", action="store_true")
    ap.add_argument("--src-path")
    a = ap.parse_args(argv)

    from pyspark.sql import SparkSession

    from billflow.control.manifest import append_events

    spark = SparkSession.builder.getOrCreate()
    from pyspark.sql import functions as F

    state = spark.table(f"{a.catalog}.ops.file_state")
    rows = [r.asDict() for r in state.where((F.col("delivery_id") == a.delivery_id)
                                            & (F.col("sha256") == a.sha256)).collect()]
    if len(rows) != 1:
        sys.exit(f"expected exactly one version, found {len(rows)}")
    ev = make_release_event(rows[0], a.actor, a.reason, datetime.now(timezone.utc),
                            SUPERSEDED if a.supersede else RELEASED_MANUAL)
    append_events(spark, a.catalog, [ev])
    print(f"{ev['status']}: {ev['delivery_id']}")


if __name__ == "__main__":
    main()
