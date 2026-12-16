"""Step 4 scenarios, each one an interview question you should be able to answer."""
import dataclasses
import fnmatch
import json
import os
import shutil
from datetime import date
from pathlib import Path

import pytest

from billflow.contracts import CONTRACTS
from billflow.control.landing import KnownState, evaluate_landing, expected_dates
from billflow.sources import SOURCES
from generator.generate import generate


@pytest.fixture()
def landing(tmp_path) -> Path:
    generate(date(2026, 11, 1), 30, tmp_path / "d", seed=7, rows_per_day=50)
    return tmp_path / "d" / "landing"


def run(landing, known=None, **kw):
    known = known or KnownState()
    recs, missing = evaluate_landing(landing, known, **kw)
    return {Path(r["file_path"]).name: r for r in recs}, missing, known


def one(landing, source, glob="*"):
    return next(p for p in sorted((landing / source).rglob(glob)) if p.is_file() and not p.name.endswith(".ctl"))


def test_clean_run_statuses(landing):
    by, missing, _ = run(landing)
    assert by["fundhouse_20261103_001.csv"]["status"] == "OK"        # bad ROWS do not hold a good FILE
    assert by["fundhouse_20261103_002.csv"]["status"] == "DUPLICATE"  # same bytes, new name
    assert by["fundhouse_20261103_002.csv"]["duplicate_of"].endswith("fundhouse_20261103_001.csv")
    assert by["orders_20261102_001.json"]["status"] == "OK"
    assert by["orders_20261116_001.json"]["status"] == "SCHEMA_VIOLATION"   # unapproved column venue
    assert by["positions_20261106_001.txt"]["status"] == "OK"
    assert by["legacy_extract_20261130_001.parquet"]["status"] == "OK"
    assert missing == []


def test_evidence_levels_follow_the_mode(landing):
    by, _, _ = run(landing)
    assert by["fundhouse_20261103_001.csv"]["evidence_level"] == "STRONG"   # sidecar verified
    assert by["positions_20261106_001.txt"]["evidence_level"] == "STRONG"   # trailer verified
    assert by["orders_20261102_001.json"]["evidence_level"] == "WEAK"       # nothing to verify
    assert by["legacy_extract_20261130_001.parquet"]["evidence_level"] == "STRONG"  # marker carries claims


def test_rerun_is_idempotent(landing):
    _, _, known = run(landing)
    recs, _ = evaluate_landing(landing, known)
    assert not [r for r in recs if r["changed"]]           # held files re-evaluated, nothing new to report
    assert not [r for r in recs if r["status"] == "OK"]    # settled files are not even re-read


def test_truncated_file_is_incomplete(landing):
    f = one(landing, "fundhouse", "*20261105_001.csv")
    f.write_bytes(f.read_bytes()[: f.stat().st_size // 2])
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "INCOMPLETE"             # hash differs from the sender's


def test_truncated_json_without_any_control_file(landing):
    f = one(landing, "orders", "*20261105_001.json")
    f.write_bytes(f.read_bytes()[:-40])                      # cuts the last line mid-record
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "INCOMPLETE"             # NONE mode still catches a cut line


def test_missing_control_file_waits_then_releases(landing):
    f = one(landing, "fundhouse", "*20261105_001.csv")
    ctl = Path(str(f) + ".ctl")
    saved = ctl.read_text()
    ctl.unlink()
    by, _, known = run(landing)
    assert by[f.name]["status"] == "AWAITING_CONTROL"
    ctl.write_text(saved)                                    # the late control file arrives
    recs, _ = evaluate_landing(landing, known)
    assert {Path(r["file_path"]).name: r["status"] for r in recs}[f.name] == "OK"


def test_sidecar_count_mismatch(landing):
    f = one(landing, "fundhouse", "*20261105_001.csv")
    ctl = Path(str(f) + ".ctl")
    j = json.loads(ctl.read_text())
    j["record_count"] += 5
    ctl.write_text(json.dumps(j))
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "COUNT_MISMATCH"
    assert "record count" in by[f.name]["reason"]


def test_trailer_amount_mismatch(landing):
    f = one(landing, "positions", "*20261106_001.txt")
    lines = f.read_text().splitlines()
    lines[-1] = "TRAILER|50|1.00"
    f.write_text("\n".join(lines) + "\n")
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "COUNT_MISMATCH"
    assert "control amount" in by[f.name]["reason"]


def test_missing_trailer_is_incomplete(landing):
    f = one(landing, "positions", "*20261106_001.txt")
    f.write_text("\n".join(f.read_text().splitlines()[:-1]) + "\n")
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "INCOMPLETE"


def test_overwrite_with_new_content_is_held(landing):
    _, _, known = run(landing)
    f = one(landing, "orders", "*20261105_001.json")
    f.write_text(f.read_text().replace('"side": "B"', '"side": "S"', 3))   # same path, different bytes
    os.utime(f, (f.stat().st_atime, f.stat().st_mtime + 5))
    recs, _ = evaluate_landing(landing, known)
    r = next(r for r in recs if r["file_name"] == f.name)
    assert r["status"] == "OVERWRITE_HELD" and r["changed"]


def test_overwritten_file_with_stale_sidecar_is_incomplete(landing):
    _, _, known = run(landing)
    f = one(landing, "fundhouse", "*20261105_001.csv")
    f.write_text(f.read_text().replace("BUY", "SELL", 3))    # data changed, control file did not
    os.utime(f, (f.stat().st_atime, f.stat().st_mtime + 5))
    recs, _ = evaluate_landing(landing, known)
    assert next(r for r in recs if r["file_name"] == f.name)["status"] == "INCOMPLETE"


def test_renamed_column_and_removed_column(landing):
    f = one(landing, "fundhouse", "*20261105_001.csv")
    f.write_text(f.read_text().replace("settle_date", "value_date", 1))
    by, _, _ = run(landing)
    assert by[f.name]["status"] in ("INCOMPLETE", "SCHEMA_VIOLATION")
    # the hash no longer matches the sidecar, so first change the sidecar the way upstream would
    ctl = Path(str(f) + ".ctl")
    import hashlib
    j = json.loads(ctl.read_text())
    j["sha256"] = hashlib.sha256(f.read_bytes()).hexdigest()
    ctl.write_text(json.dumps(j))
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "SCHEMA_VIOLATION"
    assert "missing columns: settle_date" in by[f.name]["reason"] and "unapproved columns: value_date" in by[f.name]["reason"]


def test_type_change_vs_isolated_bad_rows(landing):
    f = one(landing, "positions", "*20261106_001.txt")
    lines = f.read_text().splitlines()
    out = [lines[0]]
    for ln in lines[1:-1]:
        p = ln.split("|")
        p[5] = "USD " + p[5]                                  # the whole column changed type
        out.append("|".join(p))
    out.append(lines[-1])
    f.write_text("\n".join(out) + "\n")
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "SCHEMA_VIOLATION"
    assert "market_value" in by[f.name]["reason"]


def test_approving_a_new_column_releases_held_files(landing):
    by, _, known = run(landing)
    assert by["orders_20261116_001.json"]["status"] == "SCHEMA_VIOLATION"
    approved = dict(CONTRACTS)
    approved["orders"] = dataclasses.replace(CONTRACTS["orders"], version="2", optional_columns=("venue",))
    recs, _ = evaluate_landing(landing, known, contracts=approved)
    after = {r["file_name"]: r for r in recs}
    assert after["orders_20261116_001.json"]["status"] == "OK"
    assert after["orders_20261116_001.json"]["contract_version"] == "2"


def test_missing_file_is_found_by_the_calendar(landing):
    f = one(landing, "fundhouse", "*20261110_001.csv")
    f.unlink()
    Path(str(f) + ".ctl").unlink()
    _, missing, _ = run(landing)
    assert {"source": "fundhouse", "expected_date": date(2026, 11, 10)} in missing


def test_volume_anomaly_is_flagged(landing):
    f = one(landing, "orders", "*20261112_001.json")
    f.write_text("\n".join(f.read_text().splitlines()[:5]) + "\n")   # 5 rows instead of ~50
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "ANOMALY"


def test_garbage_parquet_is_incomplete(landing):
    f = one(landing, "legacy_extract", "*.parquet")
    f.write_bytes(b"not a parquet file")
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "INCOMPLETE"


def test_temp_files_are_never_picked_up():
    for s in SOURCES.values():
        assert not fnmatch.fnmatch("fundhouse_20261105_001.csv.tmp", s.glob)
        assert not fnmatch.fnmatch("x.part", s.glob)


def test_expected_dates():
    assert len(expected_dates("business_days", date(2026, 11, 1), date(2026, 11, 30))) == 21
    assert expected_dates("fridays", date(2026, 11, 1), date(2026, 11, 30))[0] == date(2026, 11, 6)
    assert expected_dates("month_end", date(2026, 11, 1), date(2026, 12, 31)) == [date(2026, 11, 30), date(2026, 12, 31)]


def test_clean_generation_is_all_ok(tmp_path):
    generate(date(2026, 11, 1), 30, tmp_path / "c", seed=3, rows_per_day=50, anomalies=False)
    by, missing, _ = run(tmp_path / "c" / "landing")
    assert {r["status"] for r in by.values()} == {"OK"} and missing == []
    shutil.rmtree(tmp_path / "c")
