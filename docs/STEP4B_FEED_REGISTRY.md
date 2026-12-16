# Step 4B: the feed registry (50+ feeds without 50 pieces of code)

Everything here is synthetic. The feed shapes mirror common real patterns: a large CSV with a sidecar control file, a family of header/footer text feeds, change-tracking (CT) parquet tables from a legacy system, and a monthly JSON with no evidence at all.

## 1. The problem and the idea

With 4 feeds you can hard-code anything. With 50+ you cannot: every feed has its own format, cadence, size, landing place and way of proving it is complete. If each one gets its own notebook, you get 50 slightly different pipelines, and the day someone adds feed 51 they copy the wrong one.

**Idea: one registry entry per feed, one generic framework that reads it.** `src/billflow/feeds/registry.yml` is the single source of truth. Four consumers read it and nothing else:

| Consumer | What it takes from the entry |
| --- | --- |
| Bronze ingest (`sources.py`, `bronze/ingest.py`) | format, landing volume and path, glob, bronze table, discovery mode |
| File control (`control/landing.py`, `checks.py`) | completeness mode, expected columns/types, cadence, date rules, anomaly settings |
| Generator (`generator/generate.py`) | how to write the feed, what evidence to write next to it |
| Tests | the same entries, so a registry change cannot silently skip a test |

Why derive instead of keeping a second list: two lists drift. A feed gets ingested but never controlled, or the reverse, and nobody notices because nothing errors. One registry makes that state unrepresentable.

## 2. What an entry says

```yaml
- name: fundhouse
  landing: {kind: managed, volume: files}
  format: delimited          # delimited | json | parquet
  cadence: business_days     # daily | business_days | weekly:FRI | month_end
  size: {class: large, typical_mb: 3000, max_mb: 5000}
  completeness: SIDECAR      # SIDECAR | HEADER_FOOTER | MARKER | CT_SEQUENCE | NONE
```

Key fields and the reason each exists:

- **volume + kind (managed vs external).** Some feeds land straight in a Unity Catalog managed volume, others arrive through S3. The dev setup uses two managed volumes (`files`, `s3files`); in a real account `s3files` becomes an EXTERNAL volume over an external location. The registry records the difference, the code path stays the same, so moving to real S3 is a setup change and not a code change.
- **completeness mode.** What evidence the sender gives us. See section 3.
- **size class and engine.** `large` forces the Spark engine (section 5). The registry validator rejects a large feed configured with the Python engine, so a 5 GB file can never be read into driver memory by mistake.
- **cadence.** Drives the expected-file calendar: a weekly feed is not "missing" on Tuesday.
- **table.** Family members can share one bronze table (`posfeed_1..5` all write `posfeed`, tagged by `_source`). That keeps the table count sane; the cost is that a schema problem in one member affects the table, which is why each member keeps its own checkpoint.
- **discovery: listing vs file_events.** Directory listing is fine for a few hundred files per folder. For S3 feeds with many files, managed file events find the same files cheaper and faster.

## 3. Completeness modes (what each one proves)

| Mode | Evidence | Checks | Typical interview follow-up |
| --- | --- | --- | --- |
| SIDECAR | `.ctl` next to the file | count, amount, SHA-256 | What if the `.ctl` arrives late? (`AWAITING_CONTROL`, not a failure.) What if it is stale after a resend? (`INCOMPLETE`: hash differs.) |
| HEADER_FOOTER | `H\|date\|feed` first line, `T\|count` last line | footer present, footer count equals detail lines, header date equals the folder date, every detail line has the expected field count | A file filed under today but whose header says yesterday: `DATE_MISMATCH`. Truncated mid-write: no footer, `INCOMPLETE`. |
| CT_SEQUENCE | marker with `from_version`, `to_version` | each window starts where the previous released one ended; row versions fall inside the window | A missing delivery: `SEQUENCE_BREAK` on it and every successor until it is filled. A replayed window: `SEQUENCE_BREAK` (overlap). |
| NONE | nothing | readable, schema, date range, volume statistics against recent history | You cannot prove completeness. You can only detect suspicious shapes. State that honestly. |

Evidence is **transmission evidence**, not data correctness. A file can pass every check and still hold wrong transactions. Silver owns business validation.

### Why CT feeds are different

A change-tracking extract is not "today's rows". It is "everything that changed since version X, up to version Y". The only way to know nothing was skipped is that the windows chain: next `from_version` equals previous `to_version`. A count cannot tell you a whole delivery never arrived; the chain can.

Design choices worth defending:

- **Only released predecessors count.** If delivery N is held, delivery N+1 must be held too. Otherwise one bad file would let later data skip over a gap, which is exactly the failure the chain exists to catch.
- **It self-heals.** When the missing window arrives, it is checked first; its successors are re-evaluated on the following runs and release in order. Nobody edits state by hand. (`test_ct_gap_holds_successors_until_the_window_is_filled` does exactly this.)
- **Anomaly statistics are off for CT feeds.** A quiet day legitimately has few changes; volume is not a signal there. Heartbeat (empty) deliveries are the sender's way to say "nothing changed", which is different from "nothing arrived".

### Why NONE feeds still get checked

The monthly JSON has no control file, so a hard completeness check is impossible. We still do four things: parse every line (a cut line is `INCOMPLETE`), enforce the schema, compare the date range inside the file with the period it claims, and compare volume with history once there are enough observations (`min_history`). The record gets evidence level WEAK so nobody mistakes it for a verified file.

## 4. Families: WINS_1..5 and "the list can expand"

A family is one template plus members. Adding `posfeed_6` should be a one-line registry change. Two protections make that safe instead of dangerous:

- **Unregistered feed detection.** `find_unregistered` scans the landing volumes and reports any dated folder no registry entry accounts for (`UNREGISTERED_FEED`, with a hint naming the family it resembles). Without this, a new member lands, nothing ingests it, nothing errors, and the data is just absent.
- **Unmatched file detection.** A file inside a registered folder that the glob does not match (the sender switched to `.txt.gz`) is reported as `UNMATCHED_FILE`. Auto Loader would ignore it silently.

Both appear in the control job output as `ACTION NEEDED`, and both are planted by the generator so the tests prove they work (`posfeed_6`, and a `.txt.gz` for `posfeed_3`).

## 5. Scaling to multi-GB files (slice 2, designed here, not built yet)

The local inspector reads files in Python. That is correct for the small feeds and for tests, and wrong for 3 to 5 GB files. The design for large feeds, selected by `engine: spark`:

- **Header/footer:** read only the first and last bytes (byte-range), never the whole file.
- **Counts and sums:** Spark aggregates over `spark.read.text`, tokenised with `split` and `try_cast`. Spark's CSV corrupt-record column proved unreliable under column pruning in local tests (an aggregation reported 0 bad rows while a collect showed corrupt ones), so we tokenise ourselves.
- **SHA-256:** a whole-file hash is inherently sequential per file, so parallelise across files, not within one. For S3 feeds, the object checksum is the cheaper alternative.
- **Orchestration:** a plan task lists the files to check, then a `for_each_task` fans out with small and large feeds on separate concurrency limits.
- **Parity tests:** the Spark inspector must give the same verdict as the local one on the same generated data. That test is what lets you trust the fast path.

Interview framing: "I kept one verdict function (`evaluate`) that is pure and tested, and swapped only how facts are gathered. That is why the Spark path cannot change business rules."

## 6. Interview scenarios for this step

1. **Feed 51 shows up. What do you do?** Add one registry entry via PR. CI validates it (unique landing path, valid mode, large feeds on Spark). No new code.
2. **A new family member lands before anyone registered it.** `UNREGISTERED_FEED` alert; data is not ingested until onboarded. Say why silent ignoring is the dangerous default.
3. **The sender starts gzipping.** `UNMATCHED_FILE`. Auto Loader would have skipped it without a word.
4. **Header says yesterday, folder says today.** `DATE_MISMATCH`: a resend of yesterday's data filed as today's would double-count if accepted.
5. **A CT delivery is missing.** Successors held (`SEQUENCE_BREAK`), the expected-file calendar reports the missing date, and the chain self-heals when it arrives.
6. **Which feeds can you actually prove complete?** SIDECAR, HEADER_FOOTER and CT_SEQUENCE carry claims you can verify. NONE does not. Say so, and say what you do instead.
7. **Why two landing volumes?** Different arrival paths. Managed volume for direct delivery, external volume over S3 for the rest; same code, different setup.
8. **Why a shared bronze table for a family but separate checkpoints?** Fewer tables to govern, but one stream per feed so a failing member does not stall the others and each has its own schema location.
9. **Why not retry a schema or sequence failure?** Retrying cannot fix it. The fix is upstream (resend) or a human decision (approve the column).
10. **How do you know the registry is consistent with reality?** The generator writes every feed from the same registry, and the tests run control over it. If a feed's format drifts from its entry, a test fails.

## 7. What is still ahead

- Slice 2: Spark inspector with parity tests, distributed hashing.
- Slice 3: plan task plus `for_each_task`, per-feed control, an append-only table for missing and unregistered findings.
- Step 5: silver, where row-level validation, typing and deduplication live.
