# Step 4C: large files and 50+ feeds (concepts, design, interview answers)

Two problems, one principle. **Large files** break anything that reads a file into one machine's memory. **Many feeds** break anything where each feed is hand-wired. The principle behind both fixes: *separate what you conclude from how you measure, and separate what you run from which feed it runs on.*

---

## 1. Large files: the Spark inspector

### The design in one picture

```
checks.evaluate(Facts)            <- business rules, pure, identical for every engine
        ^
        |  Facts (counts, totals, columns, dates, hash, claims)
   +----+-----------------+
   | inspect_local        |  small feeds, unit tests: plain Python
   | inspect_spark        |  large feeds: executors measure, driver stays flat
   +----------------------+
```

`SparkInspector` returns the same `Facts` as the local inspector. Verdicts cannot change when you swap engines, and a parity test proves it (below).

### What runs where, and why

| Work | Where | Reason |
| --- | --- | --- |
| Whole-file SHA-256 | driver, streamed in 8 MB chunks | Hashing is sequential inside one file; Spark cannot split it. Streaming keeps memory flat for any size. Parallelism comes from *fanning out across files*, not inside a hash. |
| Header, footer, CSV column header | driver, first and last 64 KB only | You never need the middle of the file to read the ends. |
| Parquet schema and row count | driver, footer only | The footer already holds both. Zero row data read. |
| Row count, malformed rows, amount total, bad-value rates, date range, version window | executors, **one pass** | Many aggregates in one `agg()` means the file is read once, not once per check. |

**Interview line:** "Memory is flat because the driver only streams bytes and reads the ends; the heavy row work is a single distributed aggregation. The expensive thing, the hash, is bounded by disk throughput and parallelised across files."

### Decisions you should be able to defend

1. **Why tokenise text ourselves instead of `spark.read.csv`?** In local tests the CSV corrupt-record column was unreliable under column pruning: an aggregate reported 0 bad rows while `collect()` showed corrupt ones. Reading lines as text and splitting gives results we can compare to the local engine.
2. **Why `try_cast`?** A bad value becomes NULL instead of failing the whole job. We count NULLs where the source was not empty: that is the bad-value rate, which is how "a few bad rows" is told apart from "the column changed type".
3. **Why decimal(38,10)?** Money must not go through float. Sums of decimals are exact.
4. **Why one aggregation pass?** On a 5 GB file each extra pass is another full read.
5. **Why fall back to the local inspector for small feeds?** Starting Spark work for a 2 MB file costs more than reading it.

### Proof it is correct: parity tests

`tests/test_spark_parity.py` runs both inspectors over generated files for seven feeds (CSV with sidecar, header/footer text, JSON, CT parquet, monthly JSON) and demands equal Facts on every field, then forces every feed onto Spark and demands identical verdicts for the whole landing zone. This is the pattern to describe: *you prove an optimised path equals the trusted one instead of trusting it.*

### Honest limits (say these first)

- Delimited rows are split without quote handling. A feed with quoted delimiters needs a quote-aware tokenizer.
- Invalid UTF-8 bytes are replaced by Spark; the local inspector rejects them.
- JSON type checks use a pattern on the raw line, not a full parse.
- Tested on local Spark with small files. A real 3 to 5 GB run on Databricks, and its timing, have not been done.

---

## 2. Many feeds: plan, then fan out

### The shape

```
plan -> ingest_small (for_each, concurrency 10) --\
     -> ingest_large (for_each, concurrency 3)  --+-> control_small / control_large (for_each) -> landing_scan
```

- **plan** reads the registry and publishes two lists as task values (`small`, `large`).
- **for_each_task** runs one iteration per feed. One iteration = one feed = one checkpoint = one stream.
- **Two lists, two concurrency limits.** Large feeds run narrow so a few multi-GB files do not compete for the same resources; small feeds run wide. Same code, different concurrency.
- Adding feed 51: one registry entry. The job file is not touched. That is the whole point.

`resources/fleet_job.yml` defaults to the 4 demo feeds; `--params feeds=all` widens it. `resources/bronze_job.yml` remains the explicit four-task version to learn from. **Do not run both at once**: they share checkpoints.

### Why this design and not the obvious ones

| Alternative | Why not |
| --- | --- |
| 50 hand-written tasks | Unmaintainable, hits job task limits, every new feed edits the job |
| One loop in one task | One failure stops the rest, no parallelism, one giant run to retry |
| One job per feed | 50 schedules, no shared view of the run, harder dependencies |

### Parallel runs must not overwrite shared state

With many control iterations running at once, any "overwrite the table" write lets one feed erase another's result. So every writer **appends**, and views pick the latest:

- `ops.file_events` (already append-only, state is a view).
- `ops.calendar_checks` + view `ops.missing_files`: each run appends one marker row per feed checked plus a row per missing date. The view shows only the latest check per feed, so "checked, nothing missing" is distinguishable from "never checked".
- `ops.landing_findings` + view `ops.v_landing_findings`: the global scan for unregistered feeds and unmatched files, latest scan only.

Also, each iteration loads only its own feed's state (`load_rows(..., sources)`). Every rule (duplicates, sequence, history) is per feed, so this is correct and keeps 50 parallel runs from each loading the whole table.

`tests/test_fleet.py` proves it on a local Spark: two feeds' missing dates both survive, one feed clearing does not clear the other, and an empty scan clears findings.

### Control still runs when ingest fails

Control tasks use `run_if: ALL_DONE`. Hold-and-alert: one bad feed must never stop the verdict on the others.

---

## 3. A file that is still being written

**Problem.** A multi-GB file takes minutes to land. If control hashes it halfway it will report INCOMPLETE; if the feed has no control evidence, a half-written file can look complete.

**Layered answer (give all four):**
1. **Sender convention:** write to a temporary name, rename when done. Our glob never matches `.tmp` or `.part`.
2. **Object store:** S3 PUT is atomic, so an object appears whole or not at all. (Volumes over FUSE do not give you that for free.)
3. **Settle window (built):** `--settle-seconds 300` skips any file modified in the last 5 minutes. No verdict, no event; it counts as arrived so the calendar does not call it missing; it is judged on a later run. Writing no event is deliberate: state is keyed by content hash, so a placeholder event would sit in `file_state` forever.
4. **Completeness evidence:** sidecar hash or footer count catches a file that was judged too early anyway.

**Interview line:** "Rename-when-done is a convention, not a guarantee, so I add a quiet-period check and still verify content against the sender's claim."

---

## 4. Scenarios to rehearse

1. **A 5 GB file, driver has 8 GB. How do you count rows and totals?** Executors aggregate in one pass; the driver only streams the hash and reads the ends.
2. **Why can't you parallelise a SHA-256?** It is a sequential chain over the bytes. Parallelise across files; or use the object store's checksum.
3. **Prove your fast path matches your slow path.** Parity tests over generated data, every Facts field, then whole-zone verdicts.
4. **You have 50 feeds and one fails ingestion. What happens to the other 49 and to control?** Isolated iterations; control still runs (`ALL_DONE`); the failed feed's files simply have no released version.
5. **Two feed runs finish at the same time and both write the missing-files table.** They only append; the view takes the latest per feed.
6. **How do you add feed 51?** One registry entry through a PR; CI validates; the next plan includes it.
7. **How do you stop three 5 GB files from starving everything?** Separate for_each with low concurrency for large feeds.
8. **A file is half-written when the job runs.** Section 3.
9. **Why not `spark.read.csv` for the counts?** Corrupt-record column unreliable under pruning; we saw an aggregate disagree with `collect()`.
10. **What did you not verify?** Real-size run timing, quote-aware parsing, behaviour of an empty for_each list, and the bundle deployment itself on Databricks.

## 5. What is not proven yet

- Nothing here has run on Databricks. The bundle YAML parses locally but has not been through `databricks bundle validate`. Whether a `for_each_task` with an empty input list succeeds should be checked on the first run with a feed class that has none.
- No timing for real multi-GB files. The design is sound; the numbers are unmeasured.
