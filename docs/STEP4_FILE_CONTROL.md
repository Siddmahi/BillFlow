# Step 4: file control layer (contracts, event log, gate)

> **Important target-architecture clarification:** The current Step 4 implementation is an ingest-before-control prototype. The approved target is: completed delivery -> immutable raw archive of **every** received file -> validate the preserved raw copy -> accepted archive only for valid deliveries -> Auto Loader watches accepted archive only -> trusted Bronze. Invalid/empty/corrupt/duplicate/late/corrected deliveries remain preserved in raw archive with manifest state and validation evidence; they are never promoted to accepted archive or trusted Bronze. Quarantine may store a report and raw-archive pointer, not replace/delete the preserved bytes. See [BILLFLOW_MASTER_ARCHITECTURE.md](BILLFLOW_MASTER_ARCHITECTURE.md), section 5, and [IMPLEMENTATION_GAP_ANALYSIS.md](IMPLEMENTATION_GAP_ANALYSIS.md), section 5.1.

> **Implementation note:** This document explains the current Step 4 file-control prototype. It includes legacy checks and an ingest-before-control flow that must be reconciled with the approved target architecture before extending it. [`BILLFLOW_MASTER_ARCHITECTURE.md`](BILLFLOW_MASTER_ARCHITECTURE.md) is authoritative; see [`IMPLEMENTATION_GAP_ANALYSIS.md`](IMPLEMENTATION_GAP_ANALYSIS.md).

Topics: A4, A5, A6, A8, A12, B6, D5, D11, D12. Revised after design review (see "Design decisions").

## What file control is, and is not

File control proves: *the file we hold is the file the sender sent, once, complete, in the agreed shape.*
It does not prove the transactions are right. A file can have the correct hash, count, total and schema and still contain wrong prices, unknown clients or blank keys. Business validation (referential integrity, ranges, rules, reconciliation to an independent source) belongs to silver (Step 5). A test pins this boundary: a fundhouse file with unparseable amounts and blank client ids is accepted by file control.

## How it works

```text
landing files --> bronze (Auto Loader, lossless, ingests everything)
      |
      +--> file control job (run_control.py), per file, in this order:
             1 complete   evidence present and matching (.ctl / trailer / _SUCCESS, hash)
             2 identity   overwrite of a known delivery? identical bytes seen before?
             3 contract   columns, order, types vs contracts.py (strict)
             4 counts     record count and control amount vs the sender's claim
             5 anomaly    row count far from the recent median
             --> appends events to ops.file_events  (never updates anything)
      |
      +--> ops.file_state          current state = latest event per version (a view)
           ops.v_released_files    the gate: silver reads only these file versions
           ops.v_files_needing_action, ops.missing_files
```

## Identities

| Concept | Definition | Answers |
| --- | --- | --- |
| Delivery id | source + path relative to the landing root, e.g. `fundhouse/2026/11/05/fundhouse_20261105_001.csv` | Which delivery is this? Location independent, survives a bucket move |
| Content id | SHA-256 of the bytes | Have we received exactly these bytes before? |
| Version | (delivery id, content id) | One delivery has several versions only if it was overwritten |

The key (delivery id, content id) makes version rows unique. It does **not** detect duplicates. Duplicate detection is a separate, deterministic rule over content ids:

- Among identical bytes from one source, the earliest (first_seen, delivery id) is canonical.
- Later copies with the **same business date** are `DUPLICATE` (a re-send).
- Later copies with a **different business date** are `REPEATED_CONTENT`, held: usually a stale file resent as today's. A source that legitimately sends identical snapshots (for example zero-activity files) sets `allow_repeated_content=True` in its contract, with business sign-off.
- Same delivery id with different bytes is `OVERWRITE_HELD`.

## Overwrites

Policy: **an in-place overwrite is never accepted automatically.** The accepted correction path is a new delivery name (`_002`, `_v2`). If upstream insists the overwrite is the correction, an operator releases that version and a targeted bronze reprocess loads it (Step 16), because Auto Loader ignores a re-written path by default.

Detection, strongest first:
1. **Prevent it.** S3 can require conditional writes so a PUT to an existing key is refused: a bucket policy that demands the `s3:if-none-match` header ([AWS docs](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html)). Prevention beats detection.
2. **Stored fingerprint.** Every version's SHA-256 is stored, so any re-hash that differs is caught.
3. **Cheap check every run.** Settled files with unchanged size and mtime are skipped. This is a cost shortcut only. A test shows an overwrite that keeps size and mtime is invisible to it.
4. **The guarantee: `--verify-all`.** Re-hashes every file. `resources/verify_job.yml` schedules it weekly (paused until you enable it in prod). Detection delay is therefore at most one verify interval; say so in interviews.

## State changes are atomic by construction

`ops.file_events` is append-only. Current state is a view over the latest event per version. A control run, a reconcile fix and a manual release are each **one insert into one table**, so state and history cannot disagree and there is no second statement to fail. Manual decisions go through `release.py`, which requires an actor and a reason and refuses files already settled. Databricks also offers multi-statement transactions (`BEGIN ATOMIC`) but only for Unity Catalog managed tables with catalog commits enabled, on serverless, a SQL warehouse or Runtime 18.0+ ([docs](https://docs.databricks.com/aws/en/transactions/)). The event design needs none of that and is portable.

## Concurrency

If two control runs overlap (a manual run during the scheduled one, or a verify run):
- Writes are **blind appends**. They do not read-modify-write, so they do not conflict under Delta's optimistic concurrency. (A `MERGE` on a plain Delta table would have raised a conflict in one run, and Delta does not enforce key uniqueness, so we avoided MERGE.)
- Both runs may judge from a stale view and both release one of two identical files. `reconcile()` re-derives duplicate ownership from the whole state each run and appends a corrective `RECONCILED` event for the later copy. A test reproduces exactly this race.
- Operator decisions are never overturned by an automatic re-check, even under `--verify-all`.
- `max_concurrent_runs: 1` on each job lowers the odds of overlap but is a safeguard, not the correctness mechanism.
- Residual window: between a racing release and the next reconcile, silver could read both copies. Silver must read through the gate at run time, and billing runs only after a clean control pass. State this limit plainly.

## The gate identifies a file version

Bronze rows carry `_source_file`, `_file_size` and `_file_modified_ts`. Silver joins on those, not on the path alone:

```sql
SELECT b.*
FROM billflow_dev.bronze.fundhouse_txn b
JOIN billflow_dev.ops.v_released_files r
  ON r.delivery_id = regexp_extract(b._source_file, '/landing/(.*)$', 1)
 AND r.size_bytes = b._file_size
 AND r.modified_epoch_ms = unix_millis(b._file_modified_ts);
```

Corrected resends and historical versions get different (size, mtime) and different hashes, so bronze rows map to exactly one manifest version. The hash itself is not on bronze rows (hashing every row is wasteful), so the gate is as strong as size plus mtime plus prevention and the verify sweep. If a delivery has an unresolved overwritten version, the whole delivery is blocked until an operator resolves it.

## Completeness modes

| Feed | Mode | Evidence |
| --- | --- | --- |
| fundhouse (csv, 3 GB class) | SIDECAR | `.ctl` next to each file: count, amount, SHA-256 |
| posfeed_1..n (pipe txt, family) | HEADER_FOOTER | first line `H|date|feed`, last line `T|count`, inside the file |
| legacy_* (parquet, CT tables) | CT_SEQUENCE | `_SUCCESS` carries `from_version`/`to_version`; windows must chain |
| orders, opsmonthly (json) | NONE | nothing: delivery contract, calendar, statistics |

See [STEP4B_FEED_REGISTRY.md](STEP4B_FEED_REGISTRY.md) for how these are declared per feed.

Evidence level per file: STRONG (a claim was compared), MEDIUM (marker only), WEAK (nothing). It describes transmission evidence, not data quality.

## Status reference

| Status | Meaning | Silver reads it? | Who acts |
| --- | --- | --- | --- |
| OK | passed every file-level check | yes | nobody |
| DUPLICATE | identical bytes, same business date, already received | no | nobody, logged |
| REPEATED_CONTENT | identical bytes, different business date | no | confirm with upstream |
| AWAITING_CONTROL | control file or marker not here yet | no | wait; re-evaluated every run |
| INCOMPLETE | truncated, corrupt, unreadable, hash differs from sender's | no | upstream resends |
| OVERWRITE_HELD | known delivery now has different bytes | no (blocks the delivery) | confirm with upstream |
| SCHEMA_VIOLATION | column added, removed, renamed, reordered or type changed | no | contract PR or upstream fix |
| COUNT_MISMATCH | rows or amount differ from sender's claim | no | upstream confirms or resends |
| ANOMALY | volume far from normal | no | human review |
| RELEASED_MANUAL | operator accepted a held version | yes | audit in events |
| SUPERSEDED | operator rejected it in favour of a corrected resend | no | audit in events |

## Scenarios with interview questions

1. **Same name, same bytes, twice.** Auto Loader ignores the path; one version row. *How is ingestion idempotent?*
2. **Same bytes, new name, same date.** DUPLICATE. *`_002` arrives. Do you double-bill?*
3. **Same bytes, new name, next day's folder.** REPEATED_CONTENT. *When is identical content legitimate, and who decides?*
4. **Overwrite, different bytes.** OVERWRITE_HELD; bronze keeps the first version. *What if upstream overwrites a processed file?*
5. **Overwrite that preserves size and mtime.** Only the verify sweep (or prevention) catches it. *What can metadata checks never guarantee?*
6. **Truncated in transit.** Hash, trailer or a cut JSON line: INCOMPLETE. *Detect a partial file with and without a control file?*
7. **Control file arrives late.** AWAITING_CONTROL, then OK automatically. *The data lands before its `.ctl`?*
8. **Count or total disagrees.** COUNT_MISMATCH. *What is a control total?*
9. **Unapproved new column.** `failOnNewColumns` stops that bronze stream; the file is also SCHEMA_VIOLATION. Approval is a contract PR. *Upstream adds a column?*
10. **Renamed or removed column.** SCHEMA_VIOLATION. *Why is a rename worse than a new column?*
11. **Type change vs bad rows.** Over 5% of a column unparseable is a type change (file); a few bad values are rows (silver). *Where is the line?*
12. **File never arrives.** `ops.missing_files` from the expected-file calendar. *Most dangerous ingestion failure?*
13. **Volume collapses.** ANOMALY; the only protection for a NONE source. *No control file. How do you trust the feed?*
14. **File still being written.** Rename-when-done contract; globs never match `.tmp` or `.part`; S3 PUT is atomic. *Half-written files?*
15. **Late file after period close.** Control accepts; billing rule is Step 16. *Late data and closed invoices?*
16. **Overlapping runs.** Blind appends plus reconcile. *Two jobs inspect the same file. What happens?*
17. **Manual release.** One event, actor and reason mandatory. *"Bill it anyway": how, with an audit trail?*
18. **Everything passes, data still wrong.** Silver's job. *Completeness is not correctness: explain.*

## Operator runbook

```sql
SELECT source, delivery_id, status, reason FROM billflow_dev.ops.v_files_needing_action;
SELECT * FROM billflow_dev.ops.missing_files;
SELECT event_ts, event_type, actor, status, reason
FROM billflow_dev.ops.file_events WHERE delivery_id = 'fundhouse/2026/11/05/fundhouse_20261105_001.csv'
ORDER BY event_ts;   -- full audit trail of one delivery
```

Release or reject a held version (never by hand-written SQL):

```bash
python src/billflow/control/release.py --catalog billflow_dev --src-path . \
  --delivery-id fundhouse/2026/11/05/fundhouse_20261105_001.csv --sha256 HASH \
  --actor your_name --reason "why" [--supersede]
```

## Design decisions (from review) and remaining limits

| Review point | Decision |
| --- | --- |
| Delivery vs content identity | Separate concepts, separate columns, explicit duplicate and repeat policy |
| Overwrite detection | Stored hash, prevention at the bucket, weekly full re-hash; metadata is only a shortcut |
| Manifest and history consistency | One append-only event table; state is derived; no dual write |
| Gate identity | Join on delivery id + size + mtime; delivery blocked while an overwrite is unresolved |
| Concurrency | Blind appends, deterministic derivation, reconcile, job concurrency 1 |
| Completeness vs correctness | Documented boundary and a test; silver owns business validation |

Limits to state honestly:
- Gate strength depends on size + mtime because bronze rows do not carry the content hash. Bucket-level overwrite prevention is the real fix.
- A short window exists between a race and the next reconcile.
- The control job reads files in Python (fine for MB feeds; at GB scale count in Spark and use object-store checksums).
- Control files are not signed. The calendar ignores holidays. Anomaly thresholds need per-source tuning.
- The Spark and Delta code paths are not exercised by the local tests.
