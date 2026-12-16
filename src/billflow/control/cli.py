"""Local runner: evaluate a landing folder and print the verdict per file. No Spark needed.

    python -m generator.generate --out data
    python -m billflow.control.cli data/landing
"""
from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path

from billflow.control.landing import KnownState, evaluate_landing, find_unregistered
from billflow.registry import load_registry


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("landing", type=Path)
    a = ap.parse_args(argv)
    records, missing = evaluate_landing(a.landing, KnownState())
    for r in records:
        if r["status"] != "OK":
            print(f"{r['status']:17} {r['evidence_level']:6} {r['file_name']}  {r['reason']}")
    print()
    for status, n in sorted(Counter(r["status"] for r in records).items()):
        print(f"{status:17} {n}")
    for m in missing:
        print(f"MISSING           {m['source']} {m['expected_date']}")
    for u in find_unregistered(a.landing, load_registry()):
        print(f"{u['kind']:17} {u['volume']}/{u['feed_path']} ({u['files']} files, e.g. {u['example']})"
              + (f"; family '{u['family_hint']}'" if u["family_hint"] else ""))


if __name__ == "__main__":
    main()
