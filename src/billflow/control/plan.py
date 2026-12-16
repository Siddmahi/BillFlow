"""Plan task: decide WHAT the job fans out over. Topics: D6, C9.

A job with 50+ hand-written tasks is unmaintainable and hits the task-count limit. Instead one
small task reads the registry and publishes lists of feeds as task values; the job runs a
for_each_task over each list, one iteration per feed:

    plan  ->  ingest (for_each over small)   ingest (for_each over large)
          ->  control (for_each ...)  ->  landing scan (once)

Why TWO lists: large feeds are slow and memory-hungry. They get a low concurrency limit so three
5 GB files do not fight each other, while small feeds fan out wide. Same code, different concurrency.
Adding feed 51 to the registry changes NOTHING in the job definition.

    python plan.py --feeds all            # every registered feed
    python plan.py --feeds demo           # the four demo feeds
    python plan.py --feeds posfeed_1,orders
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def _bootstrap_path(argv: list[str]) -> None:
    if "--src-path" in argv:
        sys.path.insert(0, argv[argv.index("--src-path") + 1])
    elif "__file__" in globals():
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


_bootstrap_path(sys.argv)

from billflow.contracts import Contract
from billflow.registry import load_registry

DEMO = ("fundhouse", "orders", "posfeed_1", "legacy_acct_master")   # one feed per landing pattern


def build_plan(registry: dict[str, Contract], feeds: str = "all") -> dict[str, list[str]]:
    """Pure function (unit-tested): which feeds run, split by size class."""
    if feeds == "all":
        chosen = list(registry)
    elif feeds == "demo":
        chosen = list(DEMO)
    else:
        chosen = [f.strip() for f in feeds.split(",") if f.strip()]
    unknown = [f for f in chosen if f not in registry]
    if unknown:
        raise ValueError(f"unknown feed(s) {unknown}")
    large = sorted(f for f in chosen if registry[f].engine == "spark")
    small = sorted(f for f in chosen if registry[f].engine != "spark")
    return {"small": small, "large": large}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--feeds", default="all")
    ap.add_argument("--src-path")
    a = ap.parse_args(argv)
    plan = build_plan(load_registry(), a.feeds)
    print(json.dumps(plan))
    try:   # task values are how one task hands data to the next (read as {{tasks.plan.values.small}})
        from pyspark.dbutils import DBUtils
        from pyspark.sql import SparkSession
        dbu = DBUtils(SparkSession.builder.getOrCreate())
        dbu.jobs.taskValues.set(key="small", value=plan["small"])
        dbu.jobs.taskValues.set(key="large", value=plan["large"])
    except ImportError:
        print("not running on Databricks: task values not set")


if __name__ == "__main__":
    main()
