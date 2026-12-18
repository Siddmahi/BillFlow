# BillFlow: architecture and ingestion interview bank

Everything is synthetic. The shapes mirror real patterns: a large CSV with a control file, a family of header/footer text feeds, change-tracking (CT) parquet tables, and a monthly JSON with no evidence.

How to use this: read Part 1 once, then cover the answers and say them aloud. Each question has a model answer, follow-ups an interviewer will push with, and where relevant a "trap" (the answer that sounds fine and is wrong). Part 3 lists what is NOT built, which you should say before an interviewer finds it.

---

# Part 1: the architecture

## 1.1 The big picture

```
UPSTREAMS                      LANDING (Unity Catalog volumes)            LAKEHOUSE
fund-house CSV + .ctl  ---->   files/fundhouse/yyyy/mm/dd/        -+
position family (txt,          files/posfeed/posfeed_n/...          |   Auto Loader        bronze (append-only,
  header/footer)       ---->   s3files/legacy/<table>/ (CT parquet) +-->  per-feed stream -->  lossless, + file metadata)
legacy CT tables       ---->   s3files/orders, opsmonthly (json)    |
orders / ops json      ---->                                        |   FILE CONTROL       ops.file_events (append-only)
                                                                    +-->  verdict per  -->   ops.file_state (view)
                                                                         file version       ops.v_released_files  (GATE)
                                                                                              |
                                                                                              v
                                                                         SILVER (Step 5) reads only released versions
```

| Piece | One-line role |
| --- | --- |
| Landing volumes | Where files arrive. `files` is a managed volume; `s3files` stands in for an external volume over S3. Same code either way |
| Feed registry (`feeds/registry.yml`) | One entry per feed: format, cadence, size, how it proves completeness, columns and types. Drives everything else |
| Bronze (Auto Loader) | Appends every new file path losslessly, with `_source_file`, `_file_size`, `_file_modified_ts` |
| File control | Decides whether each file VERSION is trustworthy as a delivery. Never judges row content |
| Gate (`ops.v_released_files`) | The only door silver may read through |
| Silver (next step) | Types, dedups, validates records, owns business correctness |
| Fleet job | `plan` -> `for_each` ingest -> `for_each` control -> landing scan. 50+ feeds, no per-feed job code |

## 1.2 Your four feed patterns

| Real pattern | Registry feed | Completeness proof | Special concern |
| --- | --- | --- | --- |
| Large CSV, daily + monthly, with .ctl | fundhouse | SIDECAR: count, amount, SHA-256 | multi-GB file, Spark inspector |
| Text family, header(date)/footer(count) | posfeed_1..5 | HEADER_FOOTER | stale header date, family grows |
| CT-enabled legacy tables, parquet | legacy_* | CT_SEQUENCE: windows must chain | missing delivery, replayed window |
| Monthly JSON, no evidence | opsmonthly, orders | NONE | only statistics; weak evidence |

## 1.3 Five design principles (say these in any answer)

1. **Bronze is the evidence.** Lossless, append-only, replayable. Nothing deletes or updates it.
2. **Control is a verdict, not a transform.** It appends events; state is a view. No dual writes, no MERGE races.
3. **Conclusion and measurement are separate.** One pure verdict function; two inspectors (Python, Spark) producing identical facts, proven by parity tests.
4. **Config over code.** Feed 51 is a registry entry, not a pipeline.
5. **Completeness is not correctness.** File control proves the delivery; silver proves the data.

---

# Part 2: question bank

Format: **Q**, model answer, then *follow-ups*. Difficulty tags: [core] [senior] [stretch].

## A. Auto Loader and bronze

**A1 [core] A file `feed1.csv` is processed. The same path appears again with different content. What does Auto Loader do?**
Nothing. Auto Loader records processed files by path in its checkpoint and never compares content, so the changed file is not re-read (unless `cloudFiles.allowOverwrites` is on). *Follow-ups: Why is that dangerous in billing? How do you detect it? Why not turn on allowOverwrites?* Because the silent change is exactly what you must catch, and `allowOverwrites` would reprocess it into bronze and double-count; we detect by stored hash and hold it.

**A2 [core] Same content under a new path?**
New path means new file, so it is ingested. Content identity is our job: SHA-256 per delivery, later copies marked DUPLICATE. *Follow-up: delivery identity versus content identity?* Delivery = path relative to the landing root; content = hash; the version is the pair.

**A3 [core] How does Auto Loader give exactly-once?**
The checkpoint tracks discovered files; the Delta sink commits transactionally. After a failure the stream resumes from the checkpoint, so a batch either committed or did not. *Follow-up: why is retrying the bronze task safe?* Because it is idempotent for that reason.

**A4 [core] What does `trigger(availableNow=True)` buy you over a continuously running stream?**
Process everything new, then stop: batch cost with streaming guarantees. A scheduled job does not need a cluster running all day.

**A5 [senior] Schema evolution modes. Which did you choose and why?**
`failOnNewColumns`. Billing requires business approval for a new column, so the stream stops rather than silently adding it. `addNewColumns` (the default) would stop once then continue with the new column; `rescue` keeps data in `_rescued_data`; `none` ignores. Approval = contract change in git, then schema reset, then held files release. *Trap: "retry the job". Retrying cannot fix a schema error.*

**A6 [core] `_rescued_data` count is 0. Is the data clean?**
No. It only catches values that violate the declared or inferred schema. With text formats landing as strings nothing can violate it. Zero means no schema conflicts, not good data.

**A7 [senior] Why does bronze not cast types or clean?**
Bronze is the evidence and replay source. Casting would null out bad values you want to quarantine and explain. Typing happens in silver.

**A8 [senior] Why does the header/footer family land as raw `text` lines?**
Reading it as CSV would mis-parse the footer (different field count) and silently corrupt rows. Silver strips the H/T lines and splits detail.

**A9 [senior] Shared bronze table for a family, but one checkpoint per feed. Why?**
Fewer tables to govern, but separate streams so one failing member does not stall the others and each has its own schema location. Cost: a schema problem in one member affects the shared table.

**A10 [senior] Directory listing versus file events?**
Both find the same files. Listing is fine for hundreds of files per folder. For S3 feeds with many files, managed file events are cheaper and lower latency.

**A11 [core] Why `pathGlobFilter`?**
So Auto Loader reads only data files, never `.ctl`, `_SUCCESS`, `.tmp` or `.part`.

## B. File control: identity, duplicates, overwrites

**B1 [core] Explain delivery identity versus content identity with an example.**
Files A=`orders_001` and B=`orders_002` both hash to ABC123, C=`orders_003` hashes to XYZ789. A and B are content duplicates under different delivery identities. We store both. The earliest (first_seen, delivery id) is canonical; later same-date copies are DUPLICATE.

**B2 [senior] Identical bytes arrive under tomorrow's date. Duplicate?**
Not necessarily. Same date = DUPLICATE (a re-send). Different date = REPEATED_CONTENT, held unless the feed declares `allow_repeated_content`, because a legitimate repeated snapshot and a stale resend look identical. The business decision lives in the registry.

**B3 [senior] Same path, different bytes. What happens and who acts?**
OVERWRITE_HELD. Bronze keeps the first version (Auto Loader ignores the path). An operator accepts or rejects; if accepted, a targeted reload brings the new bytes in. Policy: an in-place overwrite is never accepted automatically. *Follow-up: how do you prevent it?* S3 conditional writes (`if-none-match`) so overwrites are impossible.

**B4 [stretch] The overwrite keeps the same size AND modified time. How do you detect it?**
You cannot with metadata. Size and mtime are only a cost shortcut. The guarantee is the stored hash plus a periodic full re-hash (`--verify-all`, weekly), plus prevention at the bucket. *Trap: "check the timestamp".*

**B5 [senior] The gate joins on delivery id + size + mtime, not the hash. Why, and what is the weakness?**
Bronze rows carry file metadata but not the hash; hashing every row is wasteful. The weakness: if two versions collided on size and mtime the gate could be ambiguous, so a delivery with an unresolved overwrite is blocked entirely until an operator resolves it.

**B6 [senior] Why event sourcing for control state instead of a status table updated in place?**
A status change is one append to one table, so state and history cannot disagree, and two overlapping runs only append. Current state is a view (latest event per version). No read-modify-write.

**B7 [senior] Two control jobs inspect the same file simultaneously. What happens?**
Both append; Delta blind appends do not conflict. State is derived deterministically. `reconcile()` repairs the race where both released one of two identical files: the later copy is demoted. Job concurrency of 1 lowers the odds but is not the correctness mechanism. *Follow-up: why not MERGE?* Delta does not enforce key uniqueness and MERGE can raise concurrent-write conflicts; appends plus deterministic derivation converge.

**B8 [core] Operator says "bill it anyway". How?**
One MANUAL event (RELEASED_MANUAL) with actor and a mandatory reason. Automatic re-checks never overturn a human decision. Everything is auditable from `file_events`.

## C. Completeness evidence per feed

**C1 [core] Is a control file mandatory?**
No, and real upstreams often do not send one. The registry declares per feed what evidence exists, and control verifies what it can: sidecar, header/footer, marker with claims, CT chain, or nothing.

**C2 [core] What does SIDECAR prove, and what if the .ctl arrives late or stale?**
Count, amount and SHA-256 against the sender's claim. Late: AWAITING_CONTROL (wait, not fail), released when it lands. Stale after a resend: hash differs, INCOMPLETE.

**C3 [senior] HEADER_FOOTER: what do you check?**
Footer present, footer count equals detail lines, header date equals the folder date, every detail line has the expected field count. A file filed under today with yesterday's header date is DATE_MISMATCH: accepting it would double-count.

**C4 [stretch] CT_SEQUENCE: why can't a row count prove completeness?**
A count cannot tell you a whole delivery never arrived. The windows must chain: next `from_version` equals previous released `to_version`. A gap or overlap is SEQUENCE_BREAK. Only released predecessors count, otherwise one held file would let later data skip over the gap. When the missing window arrives, successors release in order automatically.

**C5 [senior] A feed with no evidence at all. How do you trust it?**
You cannot prove completeness, only detect suspicious shapes: every line parses, schema holds, date range matches the period, volume against recent history once there is enough (`min_history`). It is labelled WEAK evidence, and you say so.

**C6 [core] What does STRONG, MEDIUM, WEAK evidence mean?**
How much transmission evidence was verified. It does not describe data quality.

**C7 [core] Why is volume anomaly detection off for CT feeds?**
A quiet day legitimately has few changes. A heartbeat (empty) delivery says "nothing changed", which is different from "nothing arrived".

## D. Schema and type changes

**D1 [senior] Policy for new, renamed, removed columns and type changes?**
Billing: a new column needs business approval, erroring is fine. Any rename, removal or type change is a violation (SCHEMA_VIOLATION, file held, upstream resends). Contract in git, versioned.

**D2 [senior] Why is a rename worse than a new column?**
Existing consumers break and data silently goes missing under the old name, while a new column is additive.

**D3 [stretch] Where is the line between a bad row and a bad file?**
A few unparseable values are bad rows (silver quarantines them). More than 5% of a column unparseable means the column's type changed: a file-level violation. The threshold is in the contract.

**D4 [core] Do you retry a schema failure?**
No. Retrying cannot fix it; the fix is upstream or a human decision.

## E. Missing, late, partial

**E1 [core] What is the most dangerous ingestion failure?**
A file that never arrives, because nothing errors. The expected-file calendar per cadence (daily, business days, weekly:FRI, month end) reports MISSING.

**E2 [senior] A file is still being written when the job runs.**
Four layers: sender writes to a temp name and renames when done; S3 PUT is atomic; a settle window skips files modified in the last N seconds (no verdict, no event, counted as arrived); and sidecar or footer verification catches anything judged too early. *Why no event for a settling file?* State is keyed by content hash, so a placeholder event would sit in `file_state` forever.

**E3 [core] Truncated file, with and without a control file.**
With: hash or count mismatch, INCOMPLETE. Without: parse every line; a cut JSON line is INCOMPLETE; a missing footer is INCOMPLETE.

**E4 [senior] A new feed or file shape appears unannounced (a sixth family member, or `.txt.gz`).**
Auto Loader would skip it silently. The landing scan reports UNREGISTERED_FEED and UNMATCHED_FILE as alerts, with a hint naming the family it resembles. The dangerous default is silence.

**E5 [senior] Late file after the period closed?**
Control accepts it as a delivery; whether it changes closed billing is a business rule in the billing steps, not in file control.

## F. Scale: large files and 50+ feeds

**F1 [senior] How do you check a 5 GB file without loading it into the driver?**
Row aggregates (count, malformed, amount, bad-value rates, date range) run on executors in one pass. The driver streams the hash in 8 MB chunks and reads only the first and last bytes (header, footer); parquet schema and row count come from the footer.

**F2 [senior] Why can't you parallelise a SHA-256?**
It is a sequential chain over the bytes. Parallelise across files, not within one. On S3 the object checksum is a cheaper alternative.

**F3 [senior] Why one aggregation pass?**
Each extra pass is another full read of the file.

**F4 [stretch] Why not `spark.read.csv` for the counts?**
In local tests the corrupt-record column was unreliable under column pruning: an aggregate reported 0 bad rows while `collect()` showed corrupt ones. We tokenise lines ourselves so results match the local engine.

**F5 [senior] How do you know the Spark path gives the same answer as the Python path?**
Parity tests: both inspectors over the same generated files for seven feeds, every fact compared; then the whole landing zone with every feed forced onto Spark, verdicts compared. Business rules live in one pure function, so engines cannot disagree on a conclusion.

**F6 [core] How do you run 50+ feeds without 50 pipelines?**
Registry entry per feed; a plan task publishes two lists (small, large); `for_each` runs one iteration per feed with separate concurrency (wide for small, narrow for large). Adding feed 51 changes no job file.

**F7 [senior] Parallel control runs and shared tables?**
Nothing overwrites. All writers append; views take the latest per feed. An overwrite of one shared table would let each run erase the others' results. Each iteration loads only its own feed's state, which is correct because every rule is per feed.

**F8 [senior] One feed fails ingestion. What about the other 49?**
Iterations are isolated. Control runs with `run_if: ALL_DONE`, so one bad feed never stops the verdicts on the others.

## G. Resends and corrections (the part interviewers love)

**G1 [senior] Upstream sends a corrected whole file. What happens to data already loaded?**
Bronze is append-only, so nothing existing is touched; the new rows are added beside the old. What counts is decided by control and the gate. It depends on whether the original was released.

**G2 [senior] The bad original was held at file control (count mismatch, truncated, wrong date). The corrected file arrives.**
The corrected file, under a new name, is checked from scratch and released; the original stays held and never passes the gate, so silver never sees it. An operator may mark it SUPERSEDED for the audit trail. Works today.

**G3 [stretch] The original was released, silver loaded it, then faulty RECORDS are found and a corrected whole file arrives. What happens?**
This is the gap. File control sees two valid files for one business date and nothing marks the first as replaced, so both pass the gate and billing could double-count. Today an operator supersedes the old one by hand. **Not automated.**

**G4 [stretch] How would you design the fix?**
A resend policy per feed in the registry. `snapshot` (one file is the whole truth for a date): a newer different-bytes file automatically supersedes the older. `delta` (files add changes, like CT windows): never replaced automatically; overlap is SEQUENCE_BREAK. `strict` (default, billing-sensitive): hold for a human. The old version is always kept and marked, with reason and link to the replacement.

**G5 [stretch] What must silver do after a supersede?**
Superseding only changes the gate. Silver must fix what it already loaded: replace by file (delete or overwrite rows from the old version, load the new) or reverse and repost (offsetting entries for the old rows, then the new). For anything already invoiced, reversing preserves what was billed and when; for data not yet billed, replace-by-file is simpler.

**G6 [senior] Why is a resend not just a duplicate?**
A duplicate has identical bytes. A correction has different bytes for the same business date, so hash-based duplicate detection cannot tell you it replaces something; only the feed's business semantics can.

## H. The boundary and judgement

**H1 [core] A file passes every check but the amounts are wrong. Whose job is that?**
Silver's, and reconciliation against an independent source. File control proves transmission integrity (hash, count, total, schema, date, sequence), not business correctness. Correct hash, count and total can still hold wrong trades.

**H2 [senior] What would you tell an interviewer is NOT done?**
See Part 3. Naming gaps first earns more trust than hiding them.

**H3 [core] Why is the control state append-only instead of a manifest table with updates?**
See B6; also it gives an audit trail for free, which billing needs.

**H4 [senior] Why did you derive bronze config from the registry instead of keeping a source list?**
Two lists drift: a feed gets ingested but never controlled, or the reverse, with no error. One registry makes that state unrepresentable.

---

# Part 3: scenarios to walk through aloud

Say each as: situation, what the system does, who acts, what silver sees.

1. Good file arrives. (OK, gate opens.)
2. `_002` with identical bytes, same date. (DUPLICATE.)
3. Same bytes, next day's folder. (REPEATED_CONTENT held.)
4. Same name, new bytes. (OVERWRITE_HELD, bronze keeps first.)
5. Same name, new bytes, same size and mtime. (Only hash sweep or prevention.)
6. Truncated in transit. (INCOMPLETE.)
7. Data arrives before its .ctl. (AWAITING_CONTROL, then OK.)
8. Footer count 100, file has 97. (COUNT_MISMATCH.)
9. Header date yesterday, folder today. (DATE_MISMATCH.)
10. CT delivery missing; next one arrives. (SEQUENCE_BREAK; heals when the gap fills.)
11. File never arrives. (MISSING.)
12. New column appears. (Stream stops; SCHEMA_VIOLATION; approval PR.)
13. Column type changes. (Violation; upstream resends.)
14. Sixth family member appears unregistered. (UNREGISTERED_FEED alert.)
15. Sender starts gzipping. (UNMATCHED_FILE alert.)
16. File being written during the run. (Settle window skips it.)
17. Two control runs race. (Blind appends; reconcile demotes the later copy.)
18. Operator releases a held file. (RELEASED_MANUAL, reason logged.)
19. Corrected file after a file-level failure. (Original excluded by the gate.)
20. Corrected file after the original was released. (Gap: both pass today; needs resend policy.)

---

# Part 4: what is and is not built (say this out loud)

| Area | Status |
| --- | --- |
| Auto Loader bronze per feed, registry-driven | Built; not run on Databricks since the registry change |
| File control: identity, overwrite, completeness modes, schema, calendar, anomaly, date, CT sequence, unregistered, settle window | Built and tested locally (54 tests) |
| Spark inspector for large files | Built; parity-tested on small generated files; **not timed on real 3 to 5 GB files** |
| Fleet job (plan + for_each) | Built; **not validated or run on Databricks**; empty-list behaviour unknown |
| Resend policy (snapshot, delta, strict) and automatic supersede | **Not built** (scenario 20) |
| Silver gate, replace or reverse on supersede | **Not built** (Step 5) |
| Quote-aware delimited parsing in the Spark inspector | Not built |

Closing line for an interview: "I can show you the design, the tests that pin the behaviour, and the exact list of what is unproven. The ingestion layer is verified locally; production scale and the correction flow into silver are the next steps."
