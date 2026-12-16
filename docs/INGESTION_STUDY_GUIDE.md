# Ingestion study guide (mentor edition)

Use this as your interview material for the ingestion layer. Every chapter has the same shape: the real problem, the concept, what BillFlow does, and the questions an interviewer will ask with an answer that holds up. All data is synthetic; feed shapes mirror common real patterns.

Reading order: 0 (the map) -> 1 -> 2 -> 3 -> 4 -> 5 -> 6 -> 7 (the gaps, say these out loud before an interviewer finds them).

---

## 0. The map: one sentence per layer

Files land (Unity volume or S3). **Auto Loader** moves new files into **bronze** exactly once, losslessly. **File control** decides whether each delivered file is *trustworthy as a delivery* (complete, right date, right schema, not a duplicate, no gap). **Silver** (next step) decides whether the *rows* are right. Never mix those last two: a file can be perfectly delivered and full of wrong trades.

```
upstream -> landing volume -> Auto Loader -> bronze (append-only, lossless)
                  \-> file control (events) -> gate -> silver reads only released file versions
```

Your feeds, and the pattern each one teaches:

| Real feed | Pattern | Completeness proof | Registry name |
| --- | --- | --- | --- |
| Asset-manager CSV, ~3 GB, daily + monthly | big file + sidecar control file | count, amount, SHA-256 from `.ctl` | fundhouse, fundhouse_monthly |
| Position family, txt, 200 MB to 5 GB | header (date) and footer (count) inside the file; family that grows | footer count, header date | posfeed_1..5 |
| Legacy CT tables, parquet, MBs | incremental windows | windows must chain by version | legacy_* |
| Monthly JSON, no evidence | nothing to verify | statistics only (weak evidence) | opsmonthly, orders |

---

## 1. Auto Loader: what it actually does

**Concept.** Auto Loader (`cloudFiles`) is a *file-discovery and exactly-once tracking* layer on top of Structured Streaming. It records which files it has processed in the checkpoint (RocksDB), keyed by **path**, and only reads new paths.

**The scenario you were first asked:**

| File | Content | What Auto Loader does |
| --- | --- | --- |
| feed1.csv | ABC,100 | processes |
| feed1.csv (again) | ABC,100 | path already known: not rediscovered |
| feed2.csv | ABC,100 | new path: processes (same content, it does not look at content) |
| feed2.csv | XZY,100 | same path as the previous line: ignored, **even though the content changed**, unless `cloudFiles.allowOverwrites` is on |

The lesson: **Auto Loader identity = path.** It never compares content. So duplicate-content detection and overwrite detection are *your* job, which is exactly why file control exists.

**Know these options cold**

- `cloudFiles.format`, `pathGlobFilter` (data files only: never `.ctl`, `_SUCCESS`, `.tmp`).
- `trigger(availableNow=True)`: process everything new then stop. Batch cost, streaming guarantees. Why not `processingTime`? A scheduled job does not need a cluster running all day.
- `cloudFiles.schemaLocation` + `schemaEvolutionMode`: `addNewColumns` (default, stream fails once then continues with the new column), `failOnNewColumns` (we use it: billing requires approval), `rescue`, `none`.
- `rescuedDataColumn`: values that do not fit the schema go to `_rescued_data` instead of being dropped.
- Discovery: directory listing (simple, fine for hundreds of files per folder) vs file notification / **managed file events** (S3 external locations; cheaper and lower latency at scale). Both find the same files.
- `allowOverwrites`: re-ingests an overwritten file. Danger in billing: silent duplicates. We keep it off and detect overwrites ourselves.
- Checkpoint: one stream = one checkpoint = one target table. Never share, never delete (except deliberate dev reset, together with dropping the table).

**Questions**

- *"How does Auto Loader guarantee exactly-once?"* Checkpoint of discovered files + the Delta sink's transactional commit. A retry after a failure resumes from the checkpoint; the batch either committed or it did not.
- *"Why is the bronze task safe to retry?"* The stream is idempotent: re-running reads only files not yet committed.
- *"Same file name, new content. What happens?"* Not re-read. So you need a content fingerprint. (Chapter 3.)
- *"`_rescued_data` count is 0. Is the data clean?"* Not necessarily. Rescue only catches values that violate the *inferred/declared* schema. With all-string CSV nothing can violate it, so 0 means "no schema conflicts", not "good data". Row quality is silver's job.

---

## 2. Bronze design rules (what and why)

1. **Append-only, lossless, replayable.** Keep raw. Every row carries `_source_file`, `_file_size`, `_file_modified_ts`, `_ingest_ts`, `_source`.
2. **No casting for text formats.** CSV/JSON/txt land as strings. Typing in bronze would drop or null bad values you will want to quarantine and explain later.
3. **One stream per feed, shared table per family.** The five WINS-style feeds write one `posfeed` table tagged by `_source`; each keeps its own checkpoint so one failing member does not stall the others.
4. **Text feeds with header/footer land as raw lines (`text` format).** Reading them as CSV would mis-parse the footer (different field count) and corrupt rows silently. Silver drops H/T lines and splits detail.
5. **Metadata columns are not decoration.** `_file_size` + `_file_modified_ts` + path are what the gate uses to map a bronze row to *one* file version.

**Questions**

- *"Why not clean data in bronze?"* Bronze is your evidence and replay source. Cleaning there destroys the ability to reprocess when a rule changes.
- *"Why are metadata columns added at ingest?"* Lineage, reprocessing by file, and the version gate.

---

## 3. The real-world problems, one by one

For each: what goes wrong, what BillFlow does, the status you will see, the interview line.

### 3.1 Duplicate file under a new name
Sender resends `file_002` with the same bytes as `file_001`. Auto Loader treats it as new. **Fix:** content hash (SHA-256) stored per delivery; the earliest copy is canonical, the later is `DUPLICATE`. *Line:* "Delivery identity is the path, content identity is the hash. They answer different questions."

### 3.2 Same bytes on a different business date
Identical content filed under tomorrow's folder: legitimate repeated snapshot or a stale resend? **Fix:** `REPEATED_CONTENT` held unless the feed says `allow_repeated_content`. *Line:* "Identical content is not always a duplicate; the registry records the business decision per feed."

### 3.3 Overwritten file
Same path, new bytes. Auto Loader ignores it (path known). **Fix:** stored hash; a changed hash on a known path is `OVERWRITE_HELD`, bronze keeps the first version. Detection layers: hash comparison when metadata changed, weekly full re-hash (`--verify-all`), and **prevention** with S3 conditional writes (`if-none-match`) so overwrites are impossible. *Line:* "Size and modified time are a cost shortcut, never a guarantee, so I store a fingerprint and run a periodic full verification."

### 3.4 Partial or truncated file
Transfer cut mid-file. **Fix:** completeness evidence per feed: sidecar hash/count, footer count, or for no-evidence feeds a parse of every line (a cut JSON line is `INCOMPLETE`). *Line:* "I match the proof to what the sender provides and label the strength: STRONG, MEDIUM, WEAK."

### 3.5 Control file arrives late (or never)
Data lands before its `.ctl`. **Fix:** `AWAITING_CONTROL`, not a failure; released automatically when the `.ctl` arrives. A stale `.ctl` after a resend gives `INCOMPLETE` (hash mismatch).

### 3.6 Count or amount disagrees (control totals)
Sender says 100 rows, file has 97. **Fix:** `COUNT_MISMATCH` with the reason. *Line:* "A control total is the sender's claim about the file; I compare, I do not trust."

### 3.7 Schema: new column, rename, type change
Policy for billing (your decision): new column needs business approval, erroring is acceptable; any rename/removal/type change is a violation. **Implementation:** contract in git; `failOnNewColumns` stops that bronze stream; file control marks `SCHEMA_VIOLATION`; approval is a reviewed contract change, then schema reset; held files release. Boundary: more than 5% of a column unparseable means type change (file); a few bad values are rows (silver). No retry on schema errors because retrying cannot fix them. *Line:* "A rename is worse than a new column: old consumers break and data is silently missing under the old name."

### 3.8 File never arrives
The most dangerous failure because nothing errors. **Fix:** expected-file calendar per feed cadence (daily, business days, weekly:FRI, month end) reported as `MISSING`.

### 3.9 Volume collapse with no evidence
Monthly JSON with no control file. **Fix:** statistics against recent history once there is enough (`min_history`), flagged `ANOMALY`, evidence level WEAK. *Line:* "For a feed with no evidence I cannot prove completeness, I can only detect suspicious shapes, and I say so."

### 3.10 Wrong date inside a right-looking file (WINS pattern)
Header says yesterday, folder says today. **Fix:** `DATE_MISMATCH`. Accepting it would double-count.

### 3.11 Missing delivery in an incremental (CT) feed
Counts cannot detect a whole delivery that never came. **Fix:** windows must chain: next `from_version` equals previous released `to_version`. Gap or overlap is `SEQUENCE_BREAK`; successors held until the gap fills, then released in order automatically. Only *released* predecessors count, otherwise a held file would let later data skip the gap.

### 3.12 A new feed or file shape appears unannounced
New family member (`posfeed_6`) or sender starts gzipping. Auto Loader would skip silently. **Fix:** `UNREGISTERED_FEED` and `UNMATCHED_FILE` alerts. *Line:* "The dangerous default is silence; I turn unknown things into alerts."

### 3.13 Two jobs at once
Both read old state. **Fix:** job concurrency 1, state is an append-only event log (blind appends never conflict in Delta), derived state is deterministic, and `reconcile()` repairs a race. *Line:* "I avoided MERGE on purpose: Delta does not enforce key uniqueness and MERGE can raise conflicts; appends plus deterministic derivation converge."

### 3.14 Manual override with audit
"Bill it anyway." **Fix:** one `MANUAL` event with actor and mandatory reason; automatic re-checks never overturn a human decision.

### 3.15 Completeness is not correctness
Correct hash, count, total, schema, and still wrong transactions. File control proves *delivery*. Silver validates *business content*. State this boundary in every interview.

---

## 4. The registry (how 50+ feeds scale)

One YAML entry per feed drives ingestion, control, generator and tests. Fields: landing (volume, managed vs external), format, cadence, size class, completeness mode, columns/types, date rule, anomaly settings, discovery. Validation in CI rejects duplicate landing paths, a large feed on the Python engine, missing columns, bad cadence. Families expand from a template so adding member 6 is one line.

*Question: "You inherit 50 feeds. How do you avoid 50 pipelines?"* Config-driven framework; one reviewed registry entry per feed; generic ingest and control read it; CI validates it; tests run over the same entries.

*Question: "Why derive bronze config from the registry instead of a second list?"* Two lists drift: a feed gets ingested but never controlled, silently.

---

## 5. Evidence levels and honest limits

STRONG: a claim from the sender was verified (sidecar, footer, CT chain). MEDIUM: marker present, claims not all verifiable. WEAK: nothing to verify. This describes *transmission evidence*, not data quality.

---

## 6. Large files (3 to 5 GB)

Principles you can state without any code:

- Never read a multi-GB file into driver memory. Counts and sums are Spark aggregates.
- Header and footer need only the first and last bytes (byte-range read).
- A whole-file SHA-256 is inherently sequential per file: parallelise across files, not within one. On S3, the object checksum is cheaper.
- Tune bronze reads with file-size-aware partitioning; check small-files problems for feeds that deliver many MB-sized files (the CT tables).
- Orchestrate with a plan task plus `for_each_task`, with separate concurrency for small and large feeds.

**Status:** the Spark inspector is built and parity-tested against the local one on small generated files (see [STEP4C](STEP4C_LARGE_FILES_AND_FLEET.md)). Real multi-GB timing is not measured.

---

## 7. Gaps: say these before the interviewer finds them

Audit against your real feed profiles, done 2026-12-16:

| Area | Status |
| --- | --- |
| Duplicate, overwrite, partial, late control, count mismatch, schema, missing, anomaly, date, CT sequence, unknown feed, concurrency, manual release | Built and tested locally (54 tests) |
| Multi-GB inspection in Spark (counts, hashing) | **Built** (single-pass aggregates, streamed hash) and parity-tested locally. **Not measured** on real 3 to 5 GB files or on Databricks |
| Job orchestration for 50+ feeds (plan + for_each) | **Built** (`resources/fleet_job.yml`, `plan.py`); parses locally, **not yet validated or run on Databricks** |
| "File still being written" | Settle window built (`--settle-seconds`), plus rename-when-done and sidecar/footer verification. Still no protection if a sender rewrites a file slowly in place after the quiet period: the hash and overwrite checks catch that |
| Full run on Databricks after the registry change | **Not yet run.** Auto Loader and Delta writes are not exercised by local tests (local Spark covers the state tables only) |
| Gate in silver (reads only released versions) | Defined, **Step 5** builds it |
| CT row semantics (insert/update/delete operation column, replay ordering) | Silver concern, Step 5/6 |
| Control files are not signed; calendar ignores holidays; anomaly thresholds need tuning | Known limits |

Verdict: the ingestion *design* and code now cover the real patterns you described, verified on local Spark with small data. What is missing is proof at scale and on Databricks. Do not tell an interviewer it is production-ready; tell them exactly this table.

---

## 8. Rapid-fire interview drill (answer aloud, then check)

1. Auto Loader sees `feed2.csv` twice with different content. What happens and why is that a risk in billing?
2. Name three ways a file can be "complete" per transmission but wrong.
3. SIDECAR vs HEADER_FOOTER vs CT_SEQUENCE: what does each prove and not prove?
4. Why `failOnNewColumns` for billing and not `addNewColumns`?
5. `_rescued_data` is empty. Can you claim the data is clean?
6. How do you detect an overwrite that kept the same size and timestamp?
7. A CT delivery is missing. Walk through what happens on that run and on the run when it arrives.
8. Why did you avoid MERGE for the control state?
9. A new family member arrives unregistered. What does the pipeline do and why?
10. How would you check a 5 GB file's footer count without reading it all into the driver?
11. Where is the line between a bad row and a bad file?
12. What does "STRONG evidence" mean, and what does it not mean?

Next step is Step 5 (silver): typing, deduplication, MERGE, quarantine, and the released-version gate.
