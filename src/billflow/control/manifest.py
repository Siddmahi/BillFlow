"""Delta persistence for file control. Topics: A6, B6, D5.

Event-sourced, append-only:
  ops.file_events          immutable facts. Every write is a blind append (never read-modify-write).
  ops.file_state           VIEW: latest event per version (delivery_id, sha256) = current state
  ops.v_released_files     VIEW: the gate. Silver reads only these file versions
  ops.v_files_needing_action  VIEW: what a human must look at
  ops.calendar_checks      append-only: one row per (feed, run) marker + one per expected date not found
  ops.missing_files        VIEW: the latest calendar check per feed, only the dates that never arrived
  ops.landing_findings     append-only: unregistered feeds and unmatched files seen on the landing zone
  ops.v_landing_findings   VIEW: findings of the latest scan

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
FINDINGS_DDL = ("kind STRING, volume STRING, feed_path STRING, family_hint STRING, files BIGINT, "
                "example STRING, checked_ts TIMESTAMP, run_id STRING")


def ensure_tables(spark, catalog: str) -> None:
    ops = f"{catalog}.ops"
    COLS = ", ".join(EVENT_COLS)  # explicit list: portable SQL, no Databricks-only `* EXCEPT`
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.file_events ({EVENTS_DDL})")
    # Per-feed control runs execute in PARALLEL, so nothing here may overwrite shared state: every
    # writer appends, and views pick the latest. (An overwrite of one shared table would let each
    # feed's run erase the others' findings.)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.calendar_checks ({MISSING_DDL})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.landing_findings ({FINDINGS_DDL})")
    spark.sql(f"""CREATE OR REPLACE VIEW {ops}.missing_files AS
                  SELECT c.source, c.expected_date, c.checked_ts, c.run_id FROM {ops}.calendar_checks c
                  JOIN (SELECT source, max(checked_ts) ts FROM {ops}.calendar_checks GROUP BY source) l
                    ON c.source = l.source AND c.checked_ts = l.ts
                  WHERE c.expected_date IS NOT NULL""")
    spark.sql(f"""CREATE OR REPLACE VIEW {ops}.v_landing_findings AS
                  SELECT f.* FROM {ops}.landing_findings f
                  WHERE f.checked_ts = (SELECT max(checked_ts) FROM {ops}.landing_findings) AND f.kind IS NOT NULL""")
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


def load_rows(spark, catalog: str, sources: set[str] | None = None) -> list[dict]:
    """Current state. With `sources`, only those feeds: every rule (duplicates, sequence, history) is
    per feed, so a per-feed run needs only its own rows. At 50+ feeds this is what keeps a run cheap."""
    df = spark.table(f"{catalog}.ops.file_state")
    if sources:
        df = df.where(df.source.isin(sorted(sources)))
    return [r.asDict() for r in df.collect()]


def append_events(spark, catalog: str, events: list[dict]) -> None:
    if not events:
        return
    rows = [tuple(e[c] for c in EVENT_COLS) for e in events]
    spark.createDataFrame(rows, EVENTS_DDL).write.mode("append").saveAsTable(f"{catalog}.ops.file_events")


def persist(spark, catalog: str, records: list[dict], missing: list[dict], run_id: str, now,
            sources: list[str] | None = None) -> int:
    """Append events and the calendar result. `sources` = the feeds this run checked.

    A marker row (expected_date NULL) is written per checked feed so the latest-check view can tell
    "checked and nothing missing" from "never checked". Parallel per-feed runs never collide: appends only.
    """
    changed = [r for r in records if r["changed"]]
    append_events(spark, catalog, changed)
    rows = [(m["source"], m["expected_date"], now, run_id) for m in missing]
    rows += [(s, None, now, run_id) for s in sorted(set(sources or {m["source"] for m in missing}))]
    spark.createDataFrame(rows, MISSING_DDL).write.mode("append").saveAsTable(f"{catalog}.ops.calendar_checks")
    return len(changed)


def persist_findings(spark, catalog: str, findings: list[dict], run_id: str, now) -> None:
    rows = [(u["kind"], u["volume"], u["feed_path"], u["family_hint"], u["files"], u["example"], now, run_id)
            for u in findings] or [(None, None, None, None, None, None, now, run_id)]   # marker: scanned, found nothing
    spark.createDataFrame(rows, FINDINGS_DDL).write.mode("append").saveAsTable(f"{catalog}.ops.landing_findings")
