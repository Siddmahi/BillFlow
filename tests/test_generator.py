import csv
import json
from datetime import date
from pathlib import Path

import pytest

from generator.generate import generate


@pytest.fixture(scope="module")
def out(tmp_path_factory) -> Path:
    o = tmp_path_factory.mktemp("feeds")
    generate(date(2026, 11, 1), 30, o, seed=7, scale=1.0)
    return o


def test_each_feed_uses_its_completeness_mode(out):
    landing = out / "landing"
    for p in (landing / "files" / "fundhouse").rglob("*.csv"):
        assert Path(str(p) + ".ctl").exists(), p                      # SIDECAR
    assert not list((landing / "s3files" / "orders").rglob("*.ctl"))  # NONE
    assert not list((landing / "s3files" / "opsmonthly").rglob("_SUCCESS"))  # NONE: no evidence at all
    pos = next((landing / "files" / "posfeed" / "posfeed_1" / "2026" / "11" / "06").glob("*.txt")).read_text().splitlines()
    assert pos[0].startswith("H|2026-11-06|") and pos[-1] == f"T|{len(pos) - 2}"   # HEADER_FOOTER, inside the file
    assert list((landing / "s3files" / "legacy" / "acct_master").rglob("_SUCCESS"))  # CT_SEQUENCE marker


def test_control_counts_match_csv(out):
    for ctl_path in (out / "landing" / "files" / "fundhouse").rglob("*.ctl"):
        ctl = json.loads(ctl_path.read_text())
        data = Path(str(ctl_path)[: -len(".ctl")])
        with data.open() as f:
            assert sum(1 for _ in csv.DictReader(f)) == ctl["record_count"]


def test_duplicate_file_has_same_bytes(out):
    truth = json.loads((out / "_truth" / "anomalies.json").read_text())
    dup = truth["duplicate_file"]
    files = {p.name: p for p in (out / "landing" / "files" / "fundhouse").rglob("*.csv")}
    assert files[dup["original"]].read_bytes() == files[dup["resent_as"]].read_bytes()


def test_anomalies_injected(out):
    truth = json.loads((out / "_truth" / "anomalies.json").read_text())
    assert truth["late_rows"] > 0 and truth["bad_rows"] > 0 and truth["resent_records"] > 0
    assert truth["schema_drift_from"] == "2026-11-16"


def test_schema_drift_in_orders(out):
    late = next((out / "landing" / "s3files" / "orders" / "2026" / "11" / "30").glob("*.json"))
    early = next((out / "landing" / "s3files" / "orders" / "2026" / "11" / "02").glob("*.json"))
    assert "venue" in json.loads(late.read_text().splitlines()[0])
    assert "venue" not in json.loads(early.read_text().splitlines()[0])


def test_clean_mode_has_no_anomalies(tmp_path):
    res = generate(date(2026, 11, 1), 10, tmp_path / "clean", anomalies=False)
    t = res["truth"]
    assert t["late_rows"] == t["bad_rows"] == t["resent_records"] == 0 and t["duplicate_file"] is None


def test_deterministic(tmp_path):
    a = generate(date(2026, 11, 1), 5, tmp_path / "a", seed=1)
    b = generate(date(2026, 11, 1), 5, tmp_path / "b", seed=1)
    fa = (tmp_path / "a/landing/files/fundhouse/2026/11/02/fundhouse_20261102_001.csv").read_bytes()
    fb = (tmp_path / "b/landing/files/fundhouse/2026/11/02/fundhouse_20261102_001.csv").read_bytes()
    assert a["truth"] == b["truth"] and fa == fb
