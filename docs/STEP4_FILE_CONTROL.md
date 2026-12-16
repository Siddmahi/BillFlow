# Step 4: file control layer (manifest, contracts, gate)

Topics: A4, A5, A6, A8, A12, B6, D5, D11, D12.

## How it works

```text
landing files --> bronze (Auto Loader, lossless, ingests everything)
      |
      +--> file control job (run_control.py), per file, in this order:
             1 complete   evidence present and matching (.ctl / trailer / _SUCCESS, size, SHA-256)
             2 duplicate  same bytes under another name, or same path with different bytes
             3 contract   columns, order, types vs contracts.py (strict)
             4 counts     record count and control amount vs the sender's claim
             5 anomaly    row count far from the recent median
             --> ops.file_manifest (verdict), ops.file_status_history (audit), ops.missing_files
      |
      +--> ops.v_released_files  = the gate. Silver reads ONLY these files.
           ops.v_files_needing_action = what a human must look at.
```

Bronze keeps everything, including duplicates and bad files. The manifest decides what may be billed.

## Completeness modes (per source, in contracts.py)

| Source | Mode | Evidence |
| --- | --- | --- |
| fundhouse (csv) | SIDECAR | `.ctl` next to each file: count, amount, SHA-256 |
| positions (pipe txt) | TRAILER | last record `TRAILER|count|total` |
| legacy_extract (parquet) | MARKER | `_SUCCESS` written last, carrying count, amount, hash |
| orders (json) | NONE | nothing: delivery contract, calendar, statistics |

Evidence level stored per file: STRONG (a claim was compared), MEDIUM (marker only), WEAK (nothing to compare).

## Status reference

| Status | Meaning | Silver reads it? | Who acts |
| --- | --- | --- | --- |
| OK | passed every check | yes | nobody |
| DUPLICATE | identical bytes already received | no | nobody, logged |
| AWAITING_CONTROL | control file or marker not here yet | no | wait; re-evaluated every run |
| INCOMPLETE | truncated, corrupt, unreadable, hash differs from sender's | no | upstream resends |
| OVERWRITE_HELD | known path now has different bytes | no | confirm with upstream |
| SCHEMA_VIOLATION | column added, removed, renamed, reordered or type changed | no | contract PR or upstream fix |
| COUNT_MISMATCH | rows or amount differ from sender's claim | no | upstream confirms or resends |
| ANOMALY | volume far from normal | no | human review |
| RELEASED_MANUAL | operator accepted a held file | yes | audit logged |
| SUPERSEDED | replaced by a corrected resend | no | operator sets it |

## Scenarios, with the interview question for each

1. **Same file, same name, delivered twice.** Auto Loader ignores the path. Manifest keyed on (path, hash) registers once. *Q: how do you make ingestion idempotent?*
2. **Same bytes, new name.** Auto Loader ingests it, manifest marks DUPLICATE, silver never reads it. *Q: the same file arrives as `_002`. Do you double-bill?*
3. **Same name, different bytes (overwrite).** Auto Loader ignores it by default, so bronze keeps the first version. Manifest flags OVERWRITE_HELD so someone asks upstream. *Q: what happens if upstream overwrites a processed file?*
4. **Truncated in transit.** Hash differs from the sender's, or the trailer is missing, or a JSON line is cut: INCOMPLETE. *Q: how do you detect a partial file with and without a control file?*
5. **Control file arrives late.** AWAITING_CONTROL, then OK on a later run, no manual step. *Q: the data file lands before its `.ctl`. What happens?*
6. **Count or total disagrees with the sender.** COUNT_MISMATCH. *Q: what is a control total and what do you do on mismatch?*
7. **Unapproved new column.** Auto Loader `failOnNewColumns` stops that bronze stream; the manifest independently marks the file SCHEMA_VIOLATION. Approving = contract PR, then rerun: held files are re-evaluated and released. *Q: upstream adds a column. Walk me through it.*
8. **Renamed or removed column.** SCHEMA_VIOLATION with "missing" and "unapproved" lists. Auto Loader alone would just produce nulls. *Q: why is a rename more dangerous than a new column?*
9. **Type change vs a few bad values.** A whole column failing to parse (over 5% of rows) is a type change: SCHEMA_VIOLATION. A handful of bad values is a row problem: file stays OK, rows are quarantined in silver (Step 5). *Q: where is the line between a bad row and a bad file?*
10. **File never arrives.** Per-file checks cannot see it. The expected-file calendar writes it to `ops.missing_files`. *Q: what is the most dangerous failure in file ingestion and how do you detect it?*
11. **Volume collapses (50 rows instead of 5,000).** ANOMALY. The only protection for a NONE source. *Q: no control file exists. How do you trust the feed?*
12. **File still being written.** Upstream renames when done; our globs (`*.csv`, `*.json`) never match `.tmp` or `.part`. On S3 a single PUT is atomic. *Q: how do you avoid reading a half-written file?*
13. **Late file after the period closed.** Control accepts it (OK). The billing rule (adjustment, not edit) is Step 16. *Q: late data and closed invoices?*
14. **Re-running the control job.** Settled files are skipped (same size and mtime), held files re-evaluated, MERGE keyed on (path, hash), history only on change. *Q: is your validation step safe to retry?*
15. **Operator override.** Released files get RELEASED_MANUAL with who, when, why in the history. Never edit or delete bronze. *Q: business says bill it anyway. How?*

## Operator runbook (SQL)

```sql
-- what needs action
SELECT source, file_name, status, reason FROM billflow_dev.ops.v_files_needing_action;
SELECT * FROM billflow_dev.ops.missing_files;

-- release a held file (always with a reason; the history row is the audit trail)
UPDATE billflow_dev.ops.file_manifest
SET status = 'RELEASED_MANUAL', reason = concat(reason, ' | released: <who>, <why>')
WHERE file_name = 'fundhouse_20261105_001.csv' AND status = 'COUNT_MISMATCH';
INSERT INTO billflow_dev.ops.file_status_history
SELECT file_path, sha256, status, reason, current_timestamp(), 'manual'
FROM billflow_dev.ops.file_manifest WHERE file_name = 'fundhouse_20261105_001.csv';

-- the gate, as silver will use it
SELECT b.* FROM billflow_dev.bronze.fundhouse_txn b
JOIN billflow_dev.ops.v_released_files r ON replace(b._source_file, 'dbfs:', '') = r.file_path;
```

## Known limits (say these in interviews, they show judgement)

- **Scale.** The control job reads files with plain Python. Fine for MB-sized feeds. For GB files, count and sum in Spark and use object-store checksums (S3 SHA-256) instead of re-reading bytes.
- **Path-level gate.** Bronze keeps the first version of an overwritten path, so gating by path is correct only because overwrites are not reingested. If you enable `allowOverwrites`, gate by (path, hash).
- **Control files are not signed.** A tampered file with a matching tampered `.ctl` passes. Add signatures or checksums over a separate channel when trust is low.
- **Calendar ignores holidays.** Real calendars need a holiday table.
- **Anomaly thresholds** (2x the median of the last 5 files, minimum 3 files of history) are per-source tuning, not universal.
