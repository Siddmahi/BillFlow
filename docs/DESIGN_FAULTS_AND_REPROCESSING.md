# Design: bad files, corrected resends, and reprocessing one business date (proposal, no code yet)

> **Status: superseded proposal.** Use [`BILLFLOW_MASTER_ARCHITECTURE.md`](BILLFLOW_MASTER_ARCHITECTURE.md) as the current authority for validation, corrected delivery, supersession, reprocessing and Legacy CDC semantics. This earlier proposal is retained for historical context only. See [`IMPLEMENTATION_GAP_ANALYSIS.md`](IMPLEMENTATION_GAP_ANALYSIS.md) for conflicts with the current code.

Builds on [DESIGN_PIPELINE_PATTERNS.md](DESIGN_PIPELINE_PATTERNS.md). Upstreams are automated and always resend the WHOLE file.

## 1. Two scenarios, one mechanism

| Scenario | Where the problem is found | What is needed |
| --- | --- | --- |
| 1. Faulty file: empty, invalid column, corrupted values, oversized | At file control, before silver | Hold it, alert, accept the corrected resend, continue |
| 2. Good-looking data reached silver for 10 Dec, a problem is found later, upstream resends | After silver | Replace 10 Dec only, leave every other date untouched |

Both reduce to the same three things: **version linking** (this file replaces that one), **business-date-scoped processing** (silver can rebuild one date), and **a rerun trigger** (a changed input version means the date must be reprocessed).

## 2. Scenario 1: fault taxonomy at file control

| Fault | Detected by | Verdict | Notes |
| --- | --- | --- | --- |
| Zero-byte or no records (header-only, footer `T\|0`, zero-row parquet) | size 0, row count 0 | `EMPTY_FILE` (new) | **Decided: an empty file is a failure for EVERY feed**, no per-feed exception. A genuine "nothing changed" day is handled by an operator releasing it with a logged reason (RELEASED_MANUAL), not by a config switch |
| Invalid column (renamed, removed, added, reordered) | contract compare | SCHEMA_VIOLATION | Already built |
| Type mismatch / corrupted values | bad-value rate over threshold; unparseable lines | SCHEMA_VIOLATION or INCOMPLETE | A few bad VALUES are rows (silver quarantine); more than the threshold means the column changed type (file). Already built |
| Oversized | file larger than `max_mb`, a field longer than `max_length`, or a row count far above history | `OVERSIZED` (new) | Hold before it can hurt anything. Field length needs a per-column limit in the contract. Volume spike already surfaces as ANOMALY |
| Truncated / cut | hash, footer, parse | INCOMPLETE | Already built |
| Wrong date inside | header or content date vs folder | DATE_MISMATCH | Already built |

All are **hold-and-alert**: the file stays in bronze (evidence), never passes the gate, and the alert states the reason. No retry: retrying cannot fix upstream's data.

## 3. The resend: linking a correction to what it replaces

Today a corrected resend is just another file. The new piece is **version linking**:

- A new version for the same feed and business date as an existing version is a **candidate replacement**. Control records `replaces = <delivery_id, sha256>` on the new version's event (pairing key: feed + business date, for CT feeds the window instead).
- What happens next depends on the existing version's state and the feed's **resend policy**:

| Existing version | Policy | Result |
| --- | --- | --- |
| Held (any fault verdict) | any | New version evaluated from scratch; if it passes it is released. Old stays held, marked SUPERSEDED with a link. No silver impact because the old one never passed the gate |
| Released, dataset not yet processed for that date | `snapshot` | Old marked SUPERSEDED automatically, new released. Processing sees only the new one |
| Released, dataset already processed (Scenario 2) | `snapshot` | Old marked SUPERSEDED, new released, **dataset flagged `needs_rerun` for that date** |
| Released, already processed | `strict` (default for billing-sensitive feeds) | New version held as `RESEND_PENDING_APPROVAL`. A human approves, then the same flow as the row above |
| Released | `delta` (CT windows) | Overlap is SEQUENCE_BREAK, never auto-replaced. Human decides |

The old version is **never deleted**. Bronze keeps both files' rows; the gate decides which counts.

Same-path overwrite is different: Auto Loader will not re-read a known path. Keep the rule that an in-place overwrite is held (OVERWRITE_HELD); the accepted correction path is a new file name. If upstream insists on overwriting, an operator approves and a **targeted reload of that one file** brings its rows into bronze.

## 4. Scenario 2: reprocessing 10 December only. Yes, it is possible.

Preconditions (all part of this design):
1. **Everything is keyed by business date.** Bronze rows can be mapped to a business date through their file (`_source_file` folder date, confirmed by the header or a date column). Silver tables carry `business_date`.
2. **Silver writes are idempotent per business date.** For window_batch and all_arrived datasets, a run replaces exactly that date's rows (replace-where on `business_date`, or MERGE plus delete of keys no longer present). It never touches another date.
3. **Run log records what was consumed.** `ops.dataset_runs` stores the exact file versions used for each (dataset, business_date). A superseded version appearing in an old run is how `needs_rerun` is derived, not a manual flag.

Flow for "10 Dec was wrong, upstream resent":
1. Resend lands, is controlled, and (per policy, with approval if `strict`) becomes the released version for 10 Dec; the old is SUPERSEDED.
2. Readiness view shows `dataset X, 2026-12-10: needs_rerun` (consumed version no longer current).
3. The dataset handler is invoked **for that business date only**, either automatically or on an operator's command: `process_dataset --dataset wins_positions --business-date 2026-12-10`.
4. It re-reads bronze for released versions of that date (all members, since a position set is built from the whole family), rebuilds, and replaces that date in silver.
5. A new run is logged. Other dates are untouched.

Things that must be decided or guarded:
- **Downstream already consumed it.** If gold billing already ran and invoiced on the old numbers, a silent replace is wrong. Silver replacement is automatic; anything past it needs a **period lock** and reversal entries (billing step). Until built, `strict` plus approval is the safety.
- **Late dates after a rerun.** Rebuilding 10 Dec must not change 11 Dec. True by construction if every table is date-scoped.
- **Different members changed.** Resend of one WINS member still rebuilds the whole date from all current members (a position set is not additive per member).
- **Legacy replica datasets** have no "date" to reload: silver is the cumulative result of ordered change files. Change tracking itself is done by the legacy SQL system, not in Databricks; Databricks only receives the parquet extract and applies it. Corrections come as a corrected change file or a **full resnapshot** from the legacy side. Say this explicitly in an interview: not every dataset can be reprocessed by date.

## 5. New objects and fields

| Object | Purpose |
| --- | --- |
| Statuses `EMPTY_FILE`, `OVERSIZED`, `RESEND_PENDING_APPROVAL` | New verdicts |
| Registry per feed: `max_length` per column, `resend_policy` (`snapshot`, `delta`, `strict`) | Business decisions in config |
| Event column `replaces` (delivery id + sha) | Version linking |
| `ops.dataset_runs` (append-only) | What each run consumed, for idempotency and `needs_rerun` |
| `ops.v_dataset_readiness` | Ready, missing, held, `needs_rerun`, per dataset and date |
| `process_dataset --business-date` entry point | The scoped rerun |
| Approval command for held resends | Human gate, with actor and reason, logged |

## 6. Build order (recommendation)

1. **Foundation:** new fault statuses and registry fields, version linking (`replaces`), `ops.dataset_runs`, `ops.v_dataset_readiness`. Everything else depends on these, and they close the open resend gap.
2. **WINS `window_batch`:** readiness at `run_at`, block-and-alert, catch-up until cutoff, date-scoped idempotent write, `needs_rerun` and the scoped rerun. This is the most interview-rich pattern and proves Scenario 2.
3. **Dispatcher job and deadline check:** event-driven ingestion, arrival SLA alerts. Retire the two demo jobs.
4. **IMOS `all_arrived`:** a thin variation on the readiness evaluator.
5. **Legacy `replica_apply`:** CT apply with deletes, applied-window watermark, resnapshot runbook.

Reasoning: step 1 plus 2 gives you complete answers to both of your scenarios on one dataset, end to end, before widening to the other patterns.

## 7. Scenarios to rehearse

1. Empty file arrives, any feed. (EMPTY_FILE, hold, alert. A real no-change day: operator release with a reason.)
2. File with a renamed column. (SCHEMA_VIOLATION, upstream resends.)
3. 30% of a numeric column is text. (Type change, file held.) 0.5%? (Rows; silver quarantines.)
4. A field is 10x the declared length. (OVERSIZED.)
5. Upstream resends the corrected file after a fault. (New version released, old SUPERSEDED, dataset becomes ready, catch-up runs.)
6. 10 Dec already in silver, resend arrives, policy `snapshot`. (Supersede, `needs_rerun`, rebuild 10 Dec only.)
7. Same, policy `strict`. (RESEND_PENDING_APPROVAL until a human approves.)
8. Resend arrives while the 14:00 run is executing. (The run logged its consumed versions; the new version makes it `needs_rerun`.)
9. Resend for 10 Dec after billing used it. (Silver can rebuild; period lock and reversal entries decide the rest.)
10. A CT table needs a correction. (Corrective window, or full resnapshot; never "reload a date".)
11. Why not delete the old rows from bronze? (Bronze is evidence and replay source; deletes destroy audit.)
