"""Fleet pieces: the plan, the settle window, and the append-only Delta-style state (run on local Spark)."""
import os
import shutil
from datetime import date, datetime, timezone

import pytest

from billflow.control.landing import KnownState, evaluate_landing
from billflow.control.plan import DEMO, build_plan
from billflow.registry import load_registry
from generator.generate import generate


def test_plan_splits_by_size_and_covers_everything():
    reg = load_registry()
    plan = build_plan(reg, "all")
    assert set(plan["small"]) | set(plan["large"]) == set(reg) and not set(plan["small"]) & set(plan["large"])
    assert {"fundhouse", "posfeed_1"} <= set(plan["large"]) and "orders" in plan["small"]
    demo = build_plan(reg, "demo")
    assert set(demo["small"]) | set(demo["large"]) == set(DEMO)
    assert build_plan(reg, "orders,posfeed_2") == {"small": ["orders"], "large": ["posfeed_2"]}
    with pytest.raises(ValueError):
        build_plan(reg, "nope")


def test_new_feed_needs_no_job_change():
    """Feed 51 appears in the plan the moment it is in the registry; the job definition is untouched."""
    import dataclasses
    reg = dict(load_registry())
    reg["extra_feed"] = dataclasses.replace(reg["orders"], source="extra_feed", path="extra_feed", table="extra_feed")
    assert "extra_feed" in build_plan(reg, "all")["small"]


@pytest.fixture()
def landing(tmp_path):
    generate(date(2026, 11, 1), 10, tmp_path / "d", seed=7, scale=1.0, anomalies=False)
    return tmp_path / "d" / "landing"


def test_file_still_being_written_is_not_judged(landing):
    now = datetime.now(timezone.utc)
    fresh = next((landing / "s3files" / "orders").rglob("*.json"))
    os.utime(fresh, (now.timestamp() - 5, now.timestamp() - 5))            # modified 5 seconds ago
    known = KnownState()
    recs, _ = evaluate_landing(landing, known, only={"orders"}, now=now, settle_seconds=60)
    assert fresh.name not in {r["file_name"] for r in recs}                # no verdict, no event
    assert any(fresh.as_posix().endswith(s["delivery_id"]) for s in known.settling)
    assert known.arrived["orders"]                                          # but it counts as arrived
    recs, _ = evaluate_landing(landing, known, only={"orders"}, now=now, settle_seconds=0)
    assert fresh.name in {r["file_name"] for r in recs}                     # once stable it is judged normally


# ---- state tables on local Spark: parallel per-feed runs must never overwrite each other -------------
pytest.importorskip("pyspark")
pytestmark_spark = pytest.mark.skipif(shutil.which("java") is None, reason="java required")


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession
    wh = tmp_path_factory.mktemp("wh")
    s = (SparkSession.builder.master("local[2]").appName("billflow-fleet").config("spark.ui.enabled", "false")
         .config("spark.sql.warehouse.dir", str(wh)).config("spark.sql.shuffle.partitions", "2").getOrCreate())
    s.sql("CREATE SCHEMA IF NOT EXISTS ops")
    yield s
    s.stop()


@pytestmark_spark
def test_parallel_feed_runs_do_not_erase_each_other(spark):
    from billflow.control.manifest import ensure_tables, persist, persist_findings
    ensure_tables(spark, "spark_catalog")
    t1, t2 = (datetime(2026, 12, 1, h, tzinfo=timezone.utc) for h in (1, 2))
    persist(spark, "spark_catalog", [], [{"source": "orders", "expected_date": date(2026, 11, 9)}], "r1", t1, ["orders"])
    persist(spark, "spark_catalog", [], [{"source": "posfeed_1", "expected_date": date(2026, 11, 10)}], "r2", t1, ["posfeed_1"])
    got = {(r["source"], r["expected_date"]) for r in spark.table("spark_catalog.ops.missing_files").collect()}
    assert got == {("orders", date(2026, 11, 9)), ("posfeed_1", date(2026, 11, 10))}     # both survive
    persist(spark, "spark_catalog", [], [], "r3", t2, ["orders"])                         # orders now complete
    got = {(r["source"], r["expected_date"]) for r in spark.table("spark_catalog.ops.missing_files").collect()}
    assert got == {("posfeed_1", date(2026, 11, 10))}                                      # only orders was cleared
    persist_findings(spark, "spark_catalog", [{"kind": "UNREGISTERED_FEED", "volume": "files", "feed_path": "posfeed/posfeed_6",
                                               "family_hint": "posfeed", "files": 1, "example": "x.txt"}], "r4", t1)
    assert spark.table("spark_catalog.ops.v_landing_findings").count() == 1
    persist_findings(spark, "spark_catalog", [], "r5", t2)                                # next scan finds nothing
    assert spark.table("spark_catalog.ops.v_landing_findings").count() == 0
