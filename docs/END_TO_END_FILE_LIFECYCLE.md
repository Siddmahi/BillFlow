# End to end: what happens to a file, and to the data already loaded

> **Important target-architecture clarification:** The current Step 4 implementation is an ingest-before-control prototype. The approved target is: completed delivery -> immutable raw archive of **every** received file -> validate the preserved raw copy -> accepted archive only for valid deliveries -> Auto Loader watches accepted archive only -> trusted Bronze. Invalid/empty/corrupt/duplicate/late/corrected deliveries remain preserved in raw archive with manifest state and validation evidence; they are never promoted to accepted archive or trusted Bronze. Quarantine may store a report and raw-archive pointer, not replace/delete the preserved bytes. See [BILLFLOW_MASTER_ARCHITECTURE.md](BILLFLOW_MASTER_ARCHITECTURE.md), section 5, and [IMPLEMENTATION_GAP_ANALYSIS.md](IMPLEMENTATION_GAP_ANALYSIS.md), section 5.1.

> **Implementation note:** This describes the existing Step 4 prototype, including its current ingest-before-control ordering. It is not the final trusted-Bronze design. The target validation/promotion boundary is defined in [`BILLFLOW_MASTER_ARCHITECTURE.md`](BILLFLOW_MASTER_ARCHITECTURE.md); see [`IMPLEMENTATION_GAP_ANALYSIS.md`](IMPLEMENTATION_GAP_ANALYSIS.md), section 5.1, before reusing this flow for new implementation.

One running example. Feed `posfeed_1`, business date 2026-11-09. Upstream is automated and always sends the WHOLE file.

## 1. The pipeline, in order

```
 1. LAND      upstream writes the file into the landing volume
 2. BRONZE    Auto Loader reads every NEW PATH and appends its rows to bronze (never judges, never deletes)
 3. CONTROL   file control inspects each file in the landing zone and appends a verdict event
 4. GATE      ops.v_released_files = file versions whose latest verdict is OK or RELEASED_MANUAL
 5. SILVER    reads bronze rows ONLY for released file versions (Step 5, not built yet)
```

Steps 2 and 3 are both triggered by the job and do not wait on each other for correctness: bronze ingests everything, control decides what counts. Control looks at the FILES in landing, not at bronze rows. The link between them is the bronze columns `_source_file`, `_file_size`, `_file_modified_ts`, which silver uses to join to the gate.

Three rules hold everywhere:
- **Bronze is append-only.** Nothing in it is ever updated or deleted by a new file.
- **Control never deletes either.** It only appends verdict events; current state is a view over the latest event per file version.
- **Silver is the only layer that changes what the business sees**, and it reads only through the gate.

## 2. Day 0: a good file

`posfeed_1_20261109_001.txt` lands. Bronze appends its lines. Control: footer count matches, header date is 2026-11-09, schema fine, no earlier identical bytes, volume normal. Verdict OK, so the gate lets silver read it.

## 3. Scenarios when another file arrives

For each: what bronze does, what control says, what silver sees, who acts.

| # | What arrives | Bronze | Control verdict | Silver sees | Who acts |
|---|---|---|---|---|---|
| A | Original was BAD at file level (count mismatch, truncated, wrong header date, schema change). Corrected whole file arrives as `_002` | Both files' rows are in bronze | `_001` held (COUNT_MISMATCH etc.), `_002` checked from scratch, OK | Only `_002`. `_001` rows are in bronze but never pass the gate | Operator may mark `_001` SUPERSEDED for the audit trail |
| B | Original was held. Upstream OVERWRITES the same path with corrected bytes | Auto Loader ignores the known path: bronze still holds the OLD rows | Stored hash differs: OVERWRITE_HELD | Nothing from this delivery (blocked) | Operator accepts the new version, then a targeted bronze reload brings the new rows in |
| C | Identical bytes, new name, same date (`_002` is a re-send) | Ingested (new path) | DUPLICATE | Nothing from `_002`; `_001` stays current | Nobody |
| D | Identical bytes, filed under tomorrow's folder | Ingested | REPEATED_CONTENT (held) unless the feed allows repeats | Nothing from it | Operator decides |
| E | **Original was RELEASED and silver already loaded it. Later, faulty records are found in silver and a corrected whole file arrives as `_002`** | Both files' rows in bronze | `_002` is OK on its own. **Nothing automatic marks `_001` superseded** | **Both pass the gate: double count risk** | Today: operator supersedes `_001` by hand. **Not automated yet** |
| F | Control file (.ctl) arrives after the data | Data ingested | AWAITING_CONTROL, then OK when the .ctl lands | Waits, then reads it | Nobody |
| G | CT delivery is missing, next one arrives | Ingested | Next one SEQUENCE_BREAK until the gap fills, then releases in order | Nothing past the gap | Upstream sends the missing window |
| H | File never arrives | Nothing | Calendar reports MISSING | Nothing | Upstream |
| I | New column appears | Stream stops (`failOnNewColumns`) for that feed | SCHEMA_VIOLATION | Nothing from it | Business approves, contract PR, schema reset |

Scenario E is the one that confuses people, because A to D all work and E looks the same but is not handled.

## 4. Why E is different (the gap)

In A the bad original never passed the gate, so silver never saw it. Replacing it is free: just release the corrected one.

In E the original already passed, because the problem was in the RECORDS (silver found it), not in the file's transmission. File control, by design, does not judge records. So at file level there are now two valid files for one business date. Control has no rule that says "a newer, different file for the same business date replaces the older one", because for some feeds that is right (a full snapshot) and for others it is wrong (an incremental delta).

## 5. The fix to build: a resend policy per feed (in the registry)

| Policy | Meaning | When a different-bytes file arrives for an already-released business date |
|---|---|---|
| `snapshot` | one file is the whole truth for that date (positions) | automatically mark the older version SUPERSEDED; link it to the newer |
| `delta` | files add changes (CT windows) | never replace automatically; an overlap is a SEQUENCE_BREAK |
| `strict` (default) | billing-sensitive | hold the new file for a human; never replace silently |

In every policy the old version is kept and marked, never deleted, with reason and link.

## 6. What silver must then do (Step 5)

Superseding in control only changes the gate. Silver must also fix what it already loaded from the old version:

- **Replace by file:** delete or overwrite rows from the superseded file's version, load the new one (MERGE keyed on file and business key). Simple; history of what was loaded is lost unless you keep it.
- **Reverse and repost:** write offsetting entries for the old rows, then post the new ones. More work; preserves exactly what was billed and when. Better for invoices already issued.

Billing usually needs the second for anything already invoiced, and the first for data not yet billed.

## 7. One-minute answer for an interviewer

"Bronze keeps every file as received. File control gives each file version a verdict and the gate exposes only released versions. A corrected resend is a new version: if the original was held, the gate just excludes it. If the original was already released, the registry's resend policy decides: snapshot feeds supersede automatically, billing feeds hold for a human. Silver then replaces or reverses what it loaded from the superseded version, so the business never counts a date twice."

## 8. Status

Built and tested: A, B, C, D, F, G, H, I. Not built: E (resend policy, automatic supersede) and the silver side of replacing or reversing.
