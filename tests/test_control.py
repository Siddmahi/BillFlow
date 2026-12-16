"""Step 4 scenarios, each one an interview question you should be able to answer."""
import csv
import dataclasses
import fnmatch
import json
import os
import shutil
from datetime import date
from pathlib import Path

import pytest

from billflow.contracts import CONTRACTS
from billflow.control.landing import KnownState, evaluate_landing, expected_dates, feed_dir
from billflow.registry import load_registry
from generator.generate import generate


@pytest.fixture()
def landing(tmp_path) -> Path:
    generate(date(2026, 11, 1), 30, tmp_path / "d", seed=7, scale=1.0)
    return tmp_path / "d" / "landing"


def run(landing, known=None, **kw):
    known = known or KnownState()
    recs, missing = evaluate_landing(landing, known, **kw)
    return {Path(r["file_path"]).name: r for r in recs}, missing, known


def one(landing, source, glob="*"):
    """First data file of a feed. The folder comes from the REGISTRY, never hard-coded."""
    base = feed_dir(landing, CONTRACTS[source])
    return next(p for p in sorted(base.rglob(glob))
                if p.is_file() and not p.name.endswith(".ctl") and p.name != "_SUCCESS")


def test_clean_run_statuses(landing):
    by, missing, _ = run(landing)
    assert by["fundhouse_20261103_001.csv"]["status"] == "OK"        # bad ROWS do not hold a good FILE
    assert by["fundhouse_20261109_002.csv"]["status"] == "DUPLICATE"  # same bytes, new name
    assert by["fundhouse_20261109_002.csv"]["duplicate_of"].endswith("fundhouse_20261109_001.csv")
    assert by["orders_20261102_001.json"]["status"] == "OK"
    assert by["orders_20261116_001.json"]["status"] == "SCHEMA_VIOLATION"   # unapproved column venue
    assert by["posfeed_1_20261106_001.txt"]["status"] == "OK"
    assert by["legacy_acct_master_20261107_001.parquet"]["status"] == "OK"
    assert missing == [] or all(m["source"] in ("posfeed_3", "legacy_acct_master") for m in missing)


def test_evidence_levels_follow_the_mode(landing):
    by, _, _ = run(landing)
    assert by["fundhouse_20261103_001.csv"]["evidence_level"] == "STRONG"   # sidecar verified
    assert by["posfeed_1_20261106_001.txt"]["evidence_level"] == "STRONG"   # trailer verified
    assert by["orders_20261102_001.json"]["evidence_level"] == "WEAK"       # nothing to verify
    assert by["legacy_acct_master_20261107_001.parquet"]["evidence_level"] == "STRONG"  # marker carries claims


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


def test_footer_count_mismatch(landing):
    f = one(landing, "posfeed_1", "*20261106_001.txt")
    lines = f.read_text().splitlines()
    lines[-1] = "T|5"                                           # footer claims 5, file holds more
    f.write_text("\n".join(lines) + "\n")
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "COUNT_MISMATCH"
    assert "record count" in by[f.name]["reason"]


def test_missing_footer_is_incomplete(landing):
    f = one(landing, "posfeed_1", "*20261106_001.txt")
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
    f = one(landing, "posfeed_1", "*20261106_001.txt")
    lines = f.read_text().splitlines()
    out = [lines[0]]
    for ln in lines[1:-1]:
        p = ln.split("|")
        p[4] = "USD " + p[4]                                  # the whole column changed type
        out.append("|".join(p))
    out.append(lines[-1])
    f.write_text("\n".join(out) + "\n")
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "SCHEMA_VIOLATION"
    assert "market_value" in by[f.name]["reason"] or "type" in by[f.name]["reason"]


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
    f = one(landing, "legacy_acct_master", "*.parquet")
    f.write_bytes(b"not a parquet file")
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "INCOMPLETE"


def test_temp_files_are_never_picked_up():
    for s in load_registry().values():
        assert not fnmatch.fnmatch("fundhouse_20261105_001.csv.tmp", s.glob)
        assert not fnmatch.fnmatch("x.part", s.glob)


def test_expected_dates():
    assert len(expected_dates("business_days", date(2026, 11, 1), date(2026, 11, 30))) == 21
    assert expected_dates("weekly:FRI", date(2026, 11, 1), date(2026, 11, 30))[0] == date(2026, 11, 6)
    assert expected_dates("month_end", date(2026, 11, 1), date(2026, 12, 31)) == [date(2026, 11, 30), date(2026, 12, 31)]


def test_clean_generation_is_all_ok(tmp_path):
    generate(date(2026, 11, 1), 30, tmp_path / "c", seed=3, scale=1.0, anomalies=False)
    by, missing, _ = run(tmp_path / "c" / "landing")
    assert {r["status"] for r in by.values()} == {"OK"} and missing == []
    shutil.rmtree(tmp_path / "c")


# ---- design review: identity, overwrite, atomic transitions, gate identity, concurrency, scope ----
from datetime import datetime, timezone

from billflow.control.landing import gate_versions, reconcile
from billflow.control.release import make_release_event

T1, T2, T3 = (datetime(2026, 12, 1, h, tzinfo=timezone.utc) for h in (1, 2, 3))
ORDERS_ONLY = {"orders": CONTRACTS["orders"]}


def put(root: Path, rel: str, data: bytes) -> Path:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(data)
    return p


@pytest.fixture()
def orders_bytes(landing) -> bytes:
    return one(landing, "orders", "*20261102_001.json").read_bytes()


def test_content_identity_vs_delivery_identity(tmp_path, orders_bytes):
    """Issue 1: A and B are content duplicates under different names; C is different content."""
    put(tmp_path, "s3files/orders/2026/11/02/orders_20261102_001.json", orders_bytes)             # A
    put(tmp_path, "s3files/orders/2026/11/02/orders_20261102_002.json", orders_bytes)             # B same bytes
    put(tmp_path, "s3files/orders/2026/11/02/orders_20261102_003.json", orders_bytes + b"\n")     # C different
    recs, _ = evaluate_landing(tmp_path, KnownState(), ORDERS_ONLY, now=T1)
    by = {r["file_name"]: r for r in recs}
    assert by["orders_20261102_001.json"]["status"] == "OK"
    assert by["orders_20261102_002.json"]["status"] == "DUPLICATE"
    assert by["orders_20261102_002.json"]["duplicate_of"] == "s3files/orders/2026/11/02/orders_20261102_001.json"
    assert by["orders_20261102_003.json"]["sha256"] != by["orders_20261102_001.json"]["sha256"]
    assert by["orders_20261102_001.json"]["sha256"] == by["orders_20261102_002.json"]["sha256"]


def test_identical_bytes_on_another_business_date_is_held_unless_allowed(tmp_path, orders_bytes):
    put(tmp_path, "s3files/orders/2026/11/02/orders_20261102_001.json", orders_bytes)
    put(tmp_path, "s3files/orders/2026/11/03/orders_20261103_001.json", orders_bytes)     # stale resend as a new day
    recs, _ = evaluate_landing(tmp_path, KnownState(), ORDERS_ONLY, now=T1)
    assert {r["file_name"]: r["status"] for r in recs}["orders_20261103_001.json"] == "REPEATED_CONTENT"
    allowed = {"orders": dataclasses.replace(CONTRACTS["orders"], allow_repeated_content=True)}
    recs, _ = evaluate_landing(tmp_path, KnownState(), allowed, now=T1)
    assert {r["file_name"]: r["status"] for r in recs}["orders_20261103_001.json"] == "OK"


def test_delivery_id_is_location_independent(landing, tmp_path):
    a, _, _ = run(landing)
    moved = tmp_path / "elsewhere"
    shutil.copytree(landing, moved)
    recs, _ = evaluate_landing(moved, KnownState())
    assert {r["delivery_id"] for r in recs} == {r["delivery_id"] for r in a.values()}


def test_overwrite_preserving_size_and_mtime_needs_verify_all(landing):
    """Issue 2: metadata is a cost shortcut, never a guarantee. The stored hash plus a full re-hash is."""
    _, _, known = run(landing)
    f = one(landing, "orders", "*20261105_001.json")
    st = f.stat()
    changed = f.read_bytes().replace(b'"WEB"', b'"API"', 1)       # same length
    assert len(changed) == st.st_size
    f.write_bytes(changed)
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns))              # restore the timestamp too
    default, _ = evaluate_landing(landing, known)
    assert f.name not in {r["file_name"] for r in default}        # the shortcut cannot see it
    full, _ = evaluate_landing(landing, known, verify_all=True)
    r = next(r for r in full if r["file_name"] == f.name)
    assert r["status"] == "OVERWRITE_HELD" and r["changed"]


def test_manual_release_is_one_event_with_guards(landing):
    """Issue 3: a decision is one appended event, so there is no second table to disagree."""
    by, _, known = run(landing)
    held = by["orders_20261116_001.json"]
    ev = make_release_event(held, "sidd", "business approved the venue column", T2)
    assert ev["status"] == "RELEASED_MANUAL" and ev["event_type"] == "MANUAL" and "venue" in ev["reason"]
    with pytest.raises(ValueError):
        make_release_event(held, "sidd", "  ", T2)                       # reason is mandatory
    with pytest.raises(ValueError):
        make_release_event(by["orders_20261102_001.json"], "sidd", "x", T2)   # already settled
    known.add(ev)
    recs, _ = evaluate_landing(landing, known, verify_all=True)          # even a full re-check
    assert "orders_20261116_001.json" not in {r["file_name"] for r in recs}  # must not overturn a human


def test_gate_uses_file_version_identity(landing):
    """Issue 4: the gate matches (delivery, size, mtime); an overwrite blocks the whole delivery."""
    by, _, known = run(landing)
    v1 = by["orders_20261105_001.json"]
    key1 = (v1["delivery_id"], v1["size_bytes"], v1["modified_epoch_ms"])
    assert key1 in gate_versions(known)
    f = one(landing, "orders", "*20261105_001.json")
    f.write_bytes(f.read_bytes() + b"\n\n")
    os.utime(f, (f.stat().st_atime, f.stat().st_mtime + 9))
    recs, _ = evaluate_landing(landing, known)
    v2 = next(r for r in recs if r["file_name"] == f.name)
    assert v2["status"] == "OVERWRITE_HELD"
    assert key1 not in gate_versions(known)                              # ambiguity: blocked until resolved
    known.add(make_release_event(v2, "sidd", "upstream confirmed this is the correction", T2))
    key2 = (v2["delivery_id"], v2["size_bytes"], v2["modified_epoch_ms"])
    assert key1 != key2 and {key1, key2} <= gate_versions(known)         # bronze rows now map to ONE version


def test_overlapping_runs_converge(tmp_path, orders_bytes):
    """Issue 5: two runs each saw only one of two identical files and both released theirs."""
    a, b = tmp_path / "run1", tmp_path / "run2"
    put(a, "s3files/orders/2026/11/02/orders_20261102_001.json", orders_bytes)
    put(b, "s3files/orders/2026/11/02/orders_20261102_002.json", orders_bytes)
    r1, _ = evaluate_landing(a, KnownState(), ORDERS_ONLY, now=T1, run_id="r1")
    r2, _ = evaluate_landing(b, KnownState(), ORDERS_ONLY, now=T2, run_id="r2")
    assert [r["status"] for r in r1 + r2] == ["OK", "OK"]                # the race: both released
    merged = KnownState([{k: v for k, v in r.items() if k != "changed"} for r in r1 + r2])
    fixes = reconcile(merged, ORDERS_ONLY, T3, "r3")
    assert len(fixes) == 1 and fixes[0]["status"] == "DUPLICATE" and fixes[0]["file_name"] == "orders_20261102_002.json"
    assert not reconcile(merged, ORDERS_ONLY, T3, "r4")                  # converged and idempotent


def test_file_control_does_not_judge_business_correctness(landing):
    """Issue 6: completeness is not correctness. A file full of business errors is still accepted."""
    f = one(landing, "fundhouse", "*20261105_001.csv")
    with f.open(newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert any(r["amount"] == "N/A" for r in rows) and any(r["client_id"] == "" for r in rows)
    by, _, _ = run(landing)
    assert by[f.name]["status"] == "OK"                                 # silver (Step 5) owns row-level validation


# ---- registry slice: families, new completeness modes, onboarding detection ----
from billflow.control.landing import find_unregistered
from billflow.registry import validate


def test_registry_expands_families_and_validates():
    reg = load_registry()
    assert {f"posfeed_{i}" for i in range(1, 6)} <= set(reg)
    assert reg["posfeed_2"].path == "posfeed/posfeed_2" and reg["posfeed_2"].table == "posfeed"   # shared bronze table
    assert reg["legacy_acct_master"].completeness_mode == "CT_SEQUENCE" and reg["orders"].volume_kind == "external"
    assert reg["fundhouse"].engine == "spark"                          # large feeds never go through the Python reader
    assert validate(list(reg.values())) == []


def test_registry_rejects_a_bad_entry():
    bad = dataclasses.replace(CONTRACTS["posfeed_1"], source="posfeed_x", path=CONTRACTS["posfeed_2"].path)
    errs = validate([*CONTRACTS.values(), bad])
    assert any("landing path already used" in e for e in errs)
    large_python = dataclasses.replace(CONTRACTS["fundhouse"], source="f2", path="f2", engine="python")
    assert any("large" in e for e in validate([large_python]))


def test_stale_header_date_is_held(landing):
    by, _, _ = run(landing)
    r = by["posfeed_2_20261109_001.txt"]
    assert r["status"] == "DATE_MISMATCH" and "2026-11-08" in r["reason"]   # yesterday's file, today's name


def test_ct_gap_holds_successors_until_the_window_is_filled(landing):
    by, missing, known = run(landing)
    assert by["legacy_acct_master_20261109_001.parquet"]["status"] == "SEQUENCE_BREAK"
    assert {"source": "legacy_acct_master", "expected_date": date(2026, 11, 8)} in missing
    # the sender re-delivers the missing window (lo, hi]: same schema as its neighbour, versions in range
    import hashlib

    import pyarrow as pa
    import pyarrow.parquet as pq
    base = feed_dir(landing, CONTRACTS["legacy_acct_master"])
    tbl = pq.read_table(base / "2026/11/07/legacy_acct_master_20261107_001.parquet")
    n = tbl.num_rows
    lo = json.loads((base / "2026/11/07/_SUCCESS").read_text())["to_version"]      # where 11-07 ended
    hi = json.loads((base / "2026/11/09/_SUCCESS").read_text())["from_version"]    # where 11-09 starts
    versions = pa.array([lo + 1 + i % (hi - lo) for i in range(n)], type=tbl.schema.field("sys_change_version").type)
    tbl = tbl.set_column(tbl.schema.get_field_index("sys_change_version"), "sys_change_version", versions)
    dst = base / "2026/11/08"
    dst.mkdir(parents=True)
    f = dst / "legacy_acct_master_20261108_001.parquet"
    pq.write_table(tbl, f)
    (dst / "_SUCCESS").write_text(json.dumps({
        "record_count": n, "sha256": hashlib.sha256(f.read_bytes()).hexdigest(),
        "from_version": lo, "to_version": hi, "control_amount": None}))
    recs, _ = evaluate_landing(landing, known)
    after = {r["file_name"]: r["status"] for r in recs}
    assert after["legacy_acct_master_20261108_001.parquet"] == "OK", [r["reason"] for r in recs if "1108" in r["file_name"]]
    # one more pass: the successors held with SEQUENCE_BREAK chain again, one link per pass is fine
    for _ in range(25):
        recs, _ = evaluate_landing(landing, known)
        for r in recs:
            after[r["file_name"]] = r["status"]
    assert after["legacy_acct_master_20261109_001.parquet"] == "OK"
    assert after["legacy_acct_master_20261130_001.parquet"] == "OK"


def test_unregistered_and_unmatched_files_are_reported(landing):
    found = {(u["kind"], u["feed_path"]) for u in find_unregistered(landing, CONTRACTS)}
    assert ("UNREGISTERED_FEED", "posfeed/posfeed_6") in found      # a sixth family member nobody onboarded
    assert ("UNMATCHED_FILE", "posfeed/posfeed_3") in found         # sender switched to .txt.gz
    assert not [u for u in find_unregistered(landing, CONTRACTS) if u["feed_path"] == "posfeed/posfeed_1"]


def test_opsmonthly_has_no_evidence_but_is_still_checked(landing):
    r = next(r for r in run(landing)[0].values() if r["file_name"].startswith("opsmonthly"))
    assert r["evidence_level"] == "WEAK" and r["status"] in ("OK", "ANOMALY")
