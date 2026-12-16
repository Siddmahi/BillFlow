"""Delta persistence for the file manifest. Topics: A6, B6, D5.

ops.file_manifest        one row per (file_path, sha256): current verdict
ops.file_status_history  append-only: every status change, never updated or deleted (audit trail)
ops.missing_files        expected files that never arrived (calendar check)
ops.v_released_files     the gate: silver reads only these paths
ops.v_files_needing_action  what a human must look at
"""
from __future__ import annotations

from datetime import datetime

MANIFEST_DDL = """
    file_path STRING, sha256 STRING, source STRING, file_name STRING, business_date DATE,
    size_bytes BIGINT, modified_epoch_ms BIGINT, completeness_mode STRING, evidence_level STRING,
    contract_version STRING, claimed_records BIGINT, claimed_amount DECIMAL(38,6),
    measured_records BIGINT, measured_amount DECIMAL(38,6), status STRING, reason STRING,
    duplicate_of STRING, first_seen_ts TIMESTAMP, last_checked_ts TIMESTAMP, run_id STRING
"""
HISTORY_DDL = "file_path STRING, sha256 STRING, status STRING, reason STRING, event_ts TIMESTAMP, run_id STRING"
MISSING_DDL = "source STRING, expected_date DATE, checked_ts TIMESTAMP, run_id STRING"
# Column order must match MANIFEST_DDL (the DDL has commas inside DECIMAL(38,6), so it is listed by hand).
MANIFEST_COLS = [
    "file_path", "sha256", "source", "file_name", "business_date", "size_bytes", "modified_epoch_ms",
    "completeness_mode", "evidence_level", "contract_version", "claimed_records", "claimed_amount",
    "measured_records", "measured_amount", "status", "reason", "duplicate_of", "first_seen_ts",
    "last_checked_ts", "run_id",
]


def ensure_tables(spark, catalog: str) -> None:
    ops = f"{catalog}.ops"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.file_manifest ({MANIFEST_DDL})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.file_status_history ({HISTORY_DDL})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.missing_files ({MISSING_DDL})")
    spark.sql(f"""CREATE OR REPLACE VIEW {ops}.v_released_files AS
                  SELECT * FROM {ops}.file_manifest WHERE status IN ('OK', 'RELEASED_MANUAL')""")
    spark.sql(f"""CREATE OR REPLACE VIEW {ops}.v_files_needing_action AS
                  SELECT * FROM {ops}.file_manifest
                  WHERE status NOT IN ('OK', 'DUPLICATE', 'SUPERSEDED', 'RELEASED_MANUAL')""")


def load_rows(spark, catalog: str) -> list[dict]:
    return [r.asDict() for r in spark.table(f"{catalog}.ops.file_manifest").collect()]


def persist(spark, catalog: str, records: list[dict], missing: list[dict], run_id: str, now: datetime) -> None:
    ops = f"{catalog}.ops"
    if records:
        rows = [tuple(r[c] for c in MANIFEST_COLS) for r in records]
        spark.createDataFrame(rows, MANIFEST_DDL).createOrReplaceTempView("_stg_manifest")
        # Keyed on (path, content hash): re-running the same files can never double-register them.
        spark.sql(f"""
            MERGE INTO {ops}.file_manifest t USING _stg_manifest s
            ON t.file_path = s.file_path AND t.sha256 = s.sha256
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")
        changed = [(r["file_path"], r["sha256"], r["status"], r["reason"], now, run_id)
                   for r in records if r["changed"]]
        if changed:
            spark.createDataFrame(changed, HISTORY_DDL).write.mode("append").saveAsTable(f"{ops}.file_status_history")
    spark.createDataFrame([(m["source"], m["expected_date"], now, run_id) for m in missing], MISSING_DDL) \
        .write.mode("overwrite").saveAsTable(f"{ops}.missing_files")
