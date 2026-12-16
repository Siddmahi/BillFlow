"""Delta persistence for file control. Topics: A6, B6, D5.

Event-sourced, append-only:
  ops.file_events          immutable facts. Every write is a blind append (never read-modify-write).
  ops.file_state           VIEW: latest event per version (delivery_id, sha256) = current state
  ops.v_released_files     VIEW: the gate. Silver reads only these file versions
  ops.v_files_needing_action  VIEW: what a human must look at
  ops.missing_files        expected files that never arrived (calendar check)

Why events: a status change is ONE insert into ONE table, so state and history cannot disagree,
and two overlapping runs only append. Databricks also offers multi-statement transactions
(BEGIN ATOMIC) for managed tables with catalog commits, but this design needs no such feature.
"""
from __future__ import annotations

EVENTS_DDL = """
    event_id STRING, event_ts TIMESTAMP, event_type STRING, actor STRING, run_id STRING,
    delivery_id STRING, file_path STRING, sha256 STRING, source STRING, file_name STRING,
    business_date DATE, size_bytes BIGINT, modified_epoch_ms BIGINT, completeness_mode STRING,
    evidence_level STRING, contract_version STRING, claimed_records BIGINT, claimed_amount DECIMAL(38,6),
    claimed_from_version BIGINT, claimed_to_version BIGINT, measured_records BIGINT, measured_amount DECIMAL(38,6), status STRING, reason STRING,
    duplicate_of STRING, first_seen_ts TIMESTAMP
"""
# Column order must match EVENTS_DDL (the DDL has commas inside DECIMAL(38,6), so it is listed by hand).
EVENT_COLS = [
    "event_id", "event_ts", "event_type", "actor", "run_id", "delivery_id", "file_path", "sha256", "source",
    "file_name", "business_date", "size_bytes", "modified_epoch_ms", "completeness_mode", "evidence_level",
    "contract_version", "claimed_records", "claimed_amount", "claimed_from_version", "claimed_to_version",
    "measured_records", "measured_amount", "status",
    "reason", "duplicate_of", "first_seen_ts",
]
MISSING_DDL = "source STRING, expected_date DATE, checked_ts TIMESTAMP, run_id STRING"


def ensure_tables(spark, catalog: str) -> None:
    ops = f"{catalog}.ops"
    COLS = ", ".join(EVENT_COLS)  # explicit list: portable SQL, no Databricks-only `* EXCEPT`
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.file_events ({EVENTS_DDL})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.missing_files ({MISSING_DDL})")
    spark.sql(f"""CREATE OR REPLACE VIEW {ops}.file_state AS
                  SELECT {COLS} FROM (
                    SELECT {COLS}, row_number() OVER (PARTITION BY delivery_id, sha256
                                                      ORDER BY event_ts DESC, event_id DESC) AS rn
                    FROM {ops}.file_events) WHERE rn = 1""")
    # A delivery with an unresolved overwritten version is blocked entirely: we cannot tell which
    # bytes bronze holds if a path, size and mtime ever collide.
    spark.sql(f"""CREATE OR REPLACE VIEW {ops}.v_released_files AS
                  SELECT s.* FROM {ops}.file_state s
                  WHERE s.status IN ('OK', 'RELEASED_MANUAL')
                    AND NOT EXISTS (SELECT 1 FROM {ops}.file_state c
                                    WHERE c.delivery_id = s.delivery_id AND c.status = 'OVERWRITE_HELD')""")
    spark.sql(f"""CREATE OR REPLACE VIEW {ops}.v_files_needing_action AS
                  SELECT * FROM {ops}.file_state
                  WHERE status NOT IN ('OK', 'DUPLICATE', 'SUPERSEDED', 'RELEASED_MANUAL')""")


def load_rows(spark, catalog: str) -> list[dict]:
    return [r.asDict() for r in spark.table(f"{catalog}.ops.file_state").collect()]


def append_events(spark, catalog: str, events: list[dict]) -> None:
    if not events:
        return
    rows = [tuple(e[c] for c in EVENT_COLS) for e in events]
    spark.createDataFrame(rows, EVENTS_DDL).write.mode("append").saveAsTable(f"{catalog}.ops.file_events")


def persist(spark, catalog: str, records: list[dict], missing: list[dict], run_id: str, now) -> int:
    changed = [r for r in records if r["changed"]]
    append_events(spark, catalog, changed)
    spark.createDataFrame([(m["source"], m["expected_date"], now, run_id) for m in missing], MISSING_DDL) \
        .write.mode("overwrite").saveAsTable(f"{catalog}.ops.missing_files")
    return len(changed)
