# Design: one ingestion layer, three processing patterns (proposal, no code yet)

> **Status: superseded proposal.** This document records an earlier design exploration, not the current contract. Confirmed decisions are in [`BILLFLOW_MASTER_ARCHITECTURE.md`](BILLFLOW_MASTER_ARCHITECTURE.md): WINS uses the 2 PM readiness check with catch-up until EOD and full business-date rebuilds; IMOS feeds process independently; Legacy sends CDC Parquet with a monotonically increasing sequence per source table. Do not implement conflicting proposal details from this file. See [`IMPLEMENTATION_GAP_ANALYSIS.md`](IMPLEMENTATION_GAP_ANALYSIS.md).

Status: PROPOSAL for confirmation. Nothing here is built. Feed names are synthetic stand-ins for the real systems (WINS-like position family, IMOS-like trade feeds, legacy SQL table replicas).

## 1. The key idea

Your three examples differ in **when and how silver is updated**, not in how files arrive. So the design has two layers with a hard boundary between them:

```
LAYER 1: COMMON, per feed, event-driven          LAYER 2: PER DATASET, one of three patterns
land -> bronze -> file control -> gate           readiness check -> processing handler -> silver
(late, invalid, duplicate, schema, sequence)     (window_batch | all_arrived | replica_apply)
```

Layer 1 answers: *is this file version trustworthy?* Layer 2 answers: *is the dataset ready, and what do we do with it?* The gate (`ops.v_released_files`) is the only interface between them. Layer 2 never reads landing or unreleased bronze rows.

## 2. Layer 1 (common, already mostly built)

- Triggered by **file arrival** (dispatcher job). The plan finds feeds that have unprocessed files and fans out only over those. Each feed runs ingest then control independently.
- Common to every feed: late delivery, duplicates, overwrite, truncation, schema contract per feed, CT sequence, missing-file deadline.
- A **deadline check** on a clock handles absence (nothing can trigger on a file that never comes). The registry gets an expected-arrival deadline per feed or per dataset.
- Weekly verify job stays.

Result: three roles for jobs (dispatch, deadline check, weekly verify). The demo and fleet jobs go away.

## 3. Layer 2: datasets and patterns

A **dataset** is the unit silver cares about: a set of feeds plus a pattern plus a target. It is declared in the registry beside the feeds.

```yaml
datasets:
  - name: wins_positions
    pattern: window_batch
    members: [posfeed_1, posfeed_2, posfeed_3, posfeed_4, posfeed_5]   # or: family: posfeed
    required: all                  # mandatory: every member must be released for the business date
    run_at: "14:00"                # Asia/Kolkata (any tz; stated explicitly)
    on_incomplete: block_and_alert # block_and_alert | process_available (explicit opt-in)
    target: silver.positions

  - name: imos_trades
    pattern: all_arrived
    members: [imos_*]              # a fixed list per business date
    trigger: on_complete           # run when the last member is released, no clock
    target: silver.trades

  - name: legacy_replica
    pattern: replica_apply
    members: [legacy_*]            # each table is independent
    key: per-table primary key in the registry
    operation_column: sys_change_operation
    target: silver.<table>         # exact replica
```

### 3.1 window_batch (WINS-like)

Files arrive at different times through the day; processing runs once at a fixed time.

1. Ingestion and control run per member as each lands (Layer 1).
2. At `run_at`, a scheduled job asks the **readiness view**: for this business date, are all required members RELEASED?
3. Ready: transform bronze (released versions only) to silver for that business date, write idempotently (replace the business date's rows, or MERGE on the business key).
4. Not ready: `block_and_alert`. The alert names the missing or held members and why (MISSING, SCHEMA_VIOLATION, SEQUENCE_BREAK, awaiting control). Nothing partial reaches silver.
5. A member released AFTER the run time: the dataset becomes ready late. A **catch-up check** (every N minutes after `run_at`, until a cutoff) runs the dataset the moment it becomes ready, so the date is not stuck waiting for tomorrow.

Why block rather than process what we have: the feeds are mandatory, and a partial position set is wrong in a way that is hard to notice downstream. `process_available` exists for datasets where partial is acceptable, and must be chosen explicitly.

### 3.2 all_arrived (IMOS-like)

Same readiness view, different trigger: no clock. After every control run, a **readiness evaluator** checks datasets whose members just changed. When the last required member is released for a business date and the dataset has not run for that date, it starts the processing run. Everything else is as in 3.1.

What "all" means must be written down: a fixed member list per business date (a calendar-aware list if some feeds do not arrive on some days).

### 3.3 replica_apply (legacy SQL tables, exact replica in silver)

**Change tracking is done by the legacy SQL system, not by Databricks.** It extracts the changes (or snapshots) to parquet and lands them in S3. Databricks never computes changes; it validates the delivery and applies it. No business transform.

What Databricks needs from the extract (a contract to agree with the legacy team):
- **An operation indicator per row** (insert, update, delete), otherwise deletes cannot be mirrored. If the extract cannot provide it, deletes need another route, for example periodic full snapshots.
- **Ordering evidence**: a version or timestamp column per row, so the latest change per key wins.
- **Delivery evidence**: ideally a marker carrying the window or batch id and a row count, so a missing delivery is detectable. If the extract provides only the data file, completeness falls back to the expected-file calendar plus the file's own checks.

Flow:
1. Control checks each delivery as usual (empty file is a failure; schema, types and count checks apply; sequence check only to the extent the extract carries window evidence).
2. The handler applies **released deliveries in order, stopping at the first gap or held delivery** for that table. Other tables continue.
3. Apply = MERGE into the silver table on the primary key: latest change per key in the delivery, delete if the latest operation is delete, otherwise upsert.
4. An **applied-delivery table** (`ops.applied_deliveries`, append-only: table, delivery, run, timestamp) is the watermark; re-running is idempotent.
5. Initial state comes from a full snapshot delivery.
6. If deliveries were lost beyond recovery, the legacy side sends a **full resnapshot**: a runbook step.

Cadence differs per table (daily, weekly, monthly). Tables are independent, so no cross-table readiness is needed.

## 4. The three pieces that make layer 2 safe

| Piece | Role |
| --- | --- |
| `ops.v_dataset_readiness` | Per dataset and business date: required members, released members, missing or held members with the reason, `ready` flag. One place to look, one place to alert from |
| `ops.dataset_runs` (append-only) | One row per processing run: dataset, business date, pattern, **the exact file versions consumed**, status, timestamps. Gives lineage, idempotency (skip if the same inputs already ran) and a trigger for reruns |
| Processing handler per pattern | `window_batch`, `all_arrived`, `replica_apply`. Small, independently testable, share the readiness and run-log pieces |

## 5. Corrections and resends (ties to the open gap)

If a member is superseded after the dataset ran (corrected resend), `dataset_runs` shows that the consumed file version is no longer current. The dataset is flagged `needs_rerun` for that business date. The rerun replaces what was loaded (window_batch, all_arrived) or, for a replica, is handled as a replayed window under the resend policy (`delta`: held for a human). The resend policy from the earlier discussion (`snapshot`, `delta`, `strict`) is therefore a per-feed setting that layer 2 reads.

## 6. Scenarios to rehearse

1. WINS_3 has not arrived at 14:00. (Blocked, alert names WINS_3, catch-up runs when it releases.)
2. WINS_2 arrived but failed control (count mismatch). (Not released, dataset not ready, alert names the reason.)
3. All members arrive at 13:55. (Run at 14:00, normal.)
4. A corrected WINS file arrives after the 14:00 run. (Superseded, `needs_rerun`, replace that business date.)
5. IMOS feeds arrive over the night, the last at 03:10. (Triggered on completion, no clock.)
6. One IMOS feed is late for three days. (Dataset blocked for those dates, each with its own alert; later dates can be ready independently.)
7. Legacy table delivery 5 is missing. (Deliveries 6, 7 held if the extract carries sequence evidence; otherwise caught by the expected-file calendar. That table stops advancing; other tables continue.)
8. Legacy delivery replayed. (Detected by hash or sequence evidence; never applied twice because of the applied-delivery watermark.)
9. A delete arrives. (Applied as a delete in the replica, needs the operation column.)
10. Deliveries lost beyond recovery. (Full resnapshot from the legacy side.)
11. Job runs twice for the same business date. (`dataset_runs` shows identical inputs, second run is a no-op.)

## 7. Decisions (confirmed 2026-12-18)

1. Incomplete mandatory dataset at run time: **block the whole business date and alert**.
2. Late member after `run_at`: **catch-up checks until an end-of-day cutoff**.
3. Replica deletes: **applied, so silver is an exact mirror**.
4. Build order: see [DESIGN_FAULTS_AND_REPROCESSING.md](DESIGN_FAULTS_AND_REPROCESSING.md), section 6.

## 8. What this does not change

Bronze stays append-only, control stays a verdict engine, and silver reads only through the gate. The new work is the dataset layer between the gate and silver.
