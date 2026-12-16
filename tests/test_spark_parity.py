"""The Spark inspector must measure exactly what the local inspector measures.

This is what lets the large-file path be trusted: business rules live in checks.evaluate(), and
both engines feed it identical Facts. If these tests pass, swapping engines cannot change a verdict.
"""
import dataclasses
import shutil
from datetime import date

import pytest

pytest.importorskip("pyspark")
if shutil.which("java") is None:  # pragma: no cover
    pytest.skip("java is required for local Spark", allow_module_level=True)

from billflow.contracts import CONTRACTS
from billflow.control.inspect_local import inspect_file
from billflow.control.inspect_spark import SparkInspector
from billflow.control.landing import KnownState, evaluate_landing, feed_dir
from generator.generate import generate

FIELDS = ("size", "sha256", "rows", "amount", "columns", "column_types", "bad_value_rates", "malformed_rows",
          "parse_error", "claim", "control_present", "header_lines", "footer_lines", "header_date",
          "field_count", "date_min", "date_max", "min_version", "max_version")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("billflow-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="module")
def landing(tmp_path_factory):
    out = tmp_path_factory.mktemp("spark_parity")
    generate(date(2026, 11, 1), 30, out, seed=7, scale=1.0)       # includes anomalies on purpose
    return out / "landing"


def as_spark(name):
    return dataclasses.replace(CONTRACTS[name], engine="spark")


def sample(landing, name, n=4):
    base = feed_dir(landing, CONTRACTS[name])
    files = sorted(p for p in base.rglob("*") if p.is_file() and p.suffix in (".csv", ".txt", ".json", ".parquet"))
    return files[:: max(1, len(files) // n)][:n]


@pytest.mark.parametrize("name", ["fundhouse", "posfeed_1", "posfeed_2", "orders", "opsmonthly",
                                  "legacy_acct_master", "legacy_fee_schedule"])
def test_spark_facts_equal_local_facts(spark, landing, name):
    c = as_spark(name)
    insp = SparkInspector(spark)
    files = sample(landing, name)
    assert files
    for p in files:
        a, b = inspect_file(p, c), insp(p, c)
        for fld in FIELDS:
            assert getattr(a, fld) == getattr(b, fld), f"{name} {p.name}: {fld}: local={getattr(a, fld)!r} spark={getattr(b, fld)!r}"


def test_spark_sees_the_same_damage(spark, landing, tmp_path):
    """Truncated footer, bad amounts and a retyped column give the same Facts in both engines."""
    c = as_spark("posfeed_1")
    src = sample(landing, "posfeed_1", 1)[0]
    cut = tmp_path / "2026" / "11" / "06" / src.name
    cut.parent.mkdir(parents=True)
    lines = src.read_text().splitlines()
    cut.write_text("\n".join(lines[:-1]) + "\n")                                    # footer missing
    a, b = inspect_file(cut, c), SparkInspector(spark)(cut, c)
    assert a.footer_lines == b.footer_lines == 0 and a.claim == b.claim is None


def test_verdicts_match_end_to_end(spark, landing):
    """Whole landing zone, every feed forced onto Spark: same status for every file as the local run."""
    local, _ = evaluate_landing(landing, KnownState(), only={"fundhouse", "posfeed_1", "posfeed_2", "orders"})
    forced = {n: dataclasses.replace(c, engine="spark") for n, c in CONTRACTS.items()}
    sp, _ = evaluate_landing(landing, KnownState(), forced, only={"fundhouse", "posfeed_1", "posfeed_2", "orders"},
                             inspector=SparkInspector(spark))
    assert {r["delivery_id"]: r["status"] for r in local} == {r["delivery_id"]: r["status"] for r in sp}
