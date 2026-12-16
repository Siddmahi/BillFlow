"""File control job: verify every landed file, record the verdict, expose the gate.

Hold-and-alert policy: a held file never fails this job and never blocks other files. The job
succeeds, appends events to ops.file_events (current state: ops.file_state), and prints what
needs action. Alerting on ops.v_files_needing_action and ops.missing_files comes in the
observability step. Overlapping runs are safe: writes are blind appends and reconcile() repairs races.

    python run_control.py --catalog billflow_dev [--src-path PATH] [--calendar-to 2026-11-30]
"""
from __future__ import annotations

import argparse
import sys
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path


def _bootstrap_path(argv: list[str]) -> None:
    # Databricks runs python-file tasks with exec(), so __file__ is not defined there.
    if "--src-path" in argv:
        sys.path.insert(0, argv[argv.index("--src-path") + 1])
    elif "__file__" in globals():
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


_bootstrap_path(sys.argv)

from billflow.control.landing import KnownState, evaluate_landing, find_unregistered
from billflow.control.manifest import ensure_tables, load_rows, persist
from billflow.registry import load_registry


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--landing-root", help="default: /Volumes/CATALOG/landing (volumes are folders under it)")
    ap.add_argument("--src-path")
    ap.add_argument("--calendar-from", type=date.fromisoformat)
    ap.add_argument("--calendar-to", type=date.fromisoformat, help="default: latest business date seen")
    ap.add_argument("--verify-all", action="store_true",
                    help="re-hash every file (the overwrite guarantee); schedule this weekly")
    ap.add_argument("--fail-on-hold", action="store_true", help="exit non-zero when files need action")
    a = ap.parse_args(argv)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%SZ")
    root = Path(a.landing_root or f"/Volumes/{a.catalog}/landing")

    ensure_tables(spark, a.catalog)
    known = KnownState(load_rows(spark, a.catalog))
    records, missing = evaluate_landing(root, known, now=now, run_id=run_id,
                                        calendar_from=a.calendar_from, calendar_to=a.calendar_to,
                                        verify_all=a.verify_all)
    appended = persist(spark, a.catalog, records, missing, run_id, now)

    print(f"run {run_id}: evaluated {len(records)} files, appended {appended} events")
    for status, n in sorted(Counter(r["status"] for r in records).items()):
        print(f"  {status:17} {n}")
    action = [r for r in records if r["changed"] and r["status"] not in ("OK", "DUPLICATE")]
    for r in action:
        print(f"ACTION NEEDED {r['status']:17} {r['file_name']}: {r['reason']}")
    for m in missing:
        print(f"ACTION NEEDED MISSING           {m['source']} {m['expected_date']}")
    # Unknown or unmatched files never reach bronze, so nothing else would ever tell you.
    unreg = find_unregistered(root, load_registry())
    for u in unreg:
        print(f"ACTION NEEDED {u['kind']:17} {u['volume']}/{u['feed_path']} ({u['files']} files, e.g. {u['example']})"
              + (f"; looks like family '{u['family_hint']}'" if u["family_hint"] else ""))
    missing = [*missing, *unreg]
    if (action or missing) and a.fail_on_hold:
        sys.exit(1)


if __name__ == "__main__":
    main()
