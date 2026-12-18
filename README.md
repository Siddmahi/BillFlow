# BillFlow

BillFlow is a synthetic financial billing lakehouse built to learn and demonstrate production-grade Data Engineering on AWS and Databricks. The target platform receives daily, weekly and monthly feeds (CSV, JSON, pipe-delimited TXT and Parquet), validates and ingests them, applies WINS/IMOS/Legacy-specific processing, and ultimately produces Silver/Gold billing data and a fixed-width `.trn` output. **Current repository status:** synthetic feeds, registry-driven ingestion, Bronze and file-control foundations exist; the WINS/IMOS/Legacy business processing, Silver/Gold transformations and `.trn` delivery are still planned.

Everything here is invented. No employer code, schemas, names or data.

- **Authoritative architecture and implementation contract:** [docs/BILLFLOW_MASTER_ARCHITECTURE.md](docs/BILLFLOW_MASTER_ARCHITECTURE.md) (v1.0).
- **Repository implementation gap analysis:** [docs/IMPLEMENTATION_GAP_ANALYSIS.md](docs/IMPLEMENTATION_GAP_ANALYSIS.md).
- **Databricks interview topic checklist:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) is retained as a learning reference; it does not override the master specification.
- Older design and Step 4 documents describe the existing ingestion prototype or earlier proposals. Where they differ from the master specification, the master specification is authoritative.

## Repo layout

| Path | What |
| --- | --- |
| `generator/generate.py` | Synthetic feed generator with injected anomalies and ground truth in `_truth/` |
| `src/billflow/sources.py` | One config entry per upstream source (format, glob, reader options, bronze table) |
| `src/billflow/bronze/ingest.py` | Auto Loader bronze ingestion, one stream per source |
| `src/billflow/contracts.py` | Schema and completeness contract per source (strict, versioned in git) |
| `src/billflow/control/` | File control: checks (pure Python), event log, gate, control job, `release.py` |
| `sql/00_setup_catalog.sql` | Unity Catalog catalog, schemas and volumes |
| `databricks.yml`, `resources/` | Declarative Automation Bundle (formerly Asset Bundles): jobs as code |
| `docs/STEP4_FILE_CONTROL.md` | How Step 4 works, 15 scenarios with interview questions, runbook |
| `tests/` | pytest, runs locally without Spark |

## Build order

Each step ends with something you can demo and topic IDs you can defend (see the checklist).

1. **Generate synthetic feeds locally.** A1
2. **Create Unity Catalog objects.** D1, D2
3. **Bronze ingestion with Auto Loader.** A2, A4, A5, A11
4. **File manifest and duplicate-file detection.** A6
5. **Silver transactions: type, dedup, MERGE, quarantine.** B1, B2, B5, A7
6. **SCD2 dimensions (client, fee schedule).** B3
7. **Gold billing run, decimal money, deterministic re-runs.** B7, B8
8. **Reconciliation gate on control totals.** B6
9. **`.trn` file, checksum and idempotent delivery.** D13, D14
10. **Lakeflow Declarative Pipeline with expectations and AUTO CDC.** D7, B4
11. **Jobs and bundles with dev and prod targets.** D6, D8
12. **Tests and CI.** D9, D10
13. **Governance: groups, grants, service principal, masks, lineage.** D3, D4, D5, D15
14. **Observability and SLAs.** D11, D12
15. **Performance lab at 50M rows.** C1 to C10
16. **Late data, outages and backfills.** A8, A9, A10, A13, B9
17. **Legacy path 2: Postgres extract to Parquet.** A12
18. **AWS-backed features: own S3, external location, file notifications.** A3, D2
19. **DR drill and interview stories.** D16

## Step 1: generate feeds (local, 10 minutes)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
python -m generator.generate --start 2026-11-01 --days 30 --out data
pytest -q
```

Then open `data/` and answer these before moving on:

- Find the duplicate file named in `data/_truth/anomalies.json`. Its name differs but its bytes and SHA-256 match. Which Auto Loader behaviour will and will not catch it?
- Open a `.ctl` file. What is it for, and why does `pathGlobFilter` exclude it from ingestion?
- Compare an orders file from 2026-11-02 with one from 2026-11-30. What changed, and what will Auto Loader do the first time it sees it?
- Find a fundhouse row whose `trade_date` is earlier than its folder date. Which date should billing use?

## Step 2 and 3: Unity Catalog and bronze (Databricks)

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition) and install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install).
2. Run `sql/00_setup_catalog.sql` in the SQL editor.
3. Upload the feeds, one command per volume (a Unity Catalog path is `/Volumes/catalog/schema/volume/...`, so the target must end in a volume name, not in the schema):
   ```bash
   databricks fs cp -r data/landing/files   dbfs:/Volumes/billflow_dev/landing/files
   databricks fs cp -r data/landing/s3files dbfs:/Volumes/billflow_dev/landing/s3files
   ```
   Both volumes must exist first (`sql/00_setup_catalog.sql` creates them).
4. Set your workspace host in `databricks.yml`, then `databricks bundle deploy -t dev` and `databricks bundle run billflow_bronze -t dev`.
5. Prove it worked:

```sql
SELECT _source, count(*) rows, count(DISTINCT _source_file) files,
       count_if(_rescued_data IS NOT NULL) rescued
FROM billflow_dev.bronze.fundhouse_txn GROUP BY _source;
```

6. Run the job again. Row counts must not change. Explain why (checkpoint, A11).

## Step 4: file control (contracts, event log, gate)

Read [docs/STEP4_FILE_CONTROL.md](docs/STEP4_FILE_CONTROL.md) first. The generator changed (each source now proves completeness differently), so reprocess from scratch:

```bash
git pull && pip install -e ".[dev]" && pytest -q
rm -rf data && python -m generator.generate --out data
python -m billflow.control.cli data/landing      # see every verdict locally, no Databricks needed
```

Then on Databricks:
1. Run `sql/99_reset_dev.sql` (drops dev tables, then run its two `dbutils.fs.rm` lines in a notebook cell).
2. Upload the new feeds (same loop as before, including `.ctl` and `_SUCCESS` files).
3. `databricks bundle deploy -t dev && databricks bundle run billflow_bronze -t dev`. The job now has a `file_control` task after the four bronze tasks.
4. Inspect:

```sql
SELECT source, status, evidence_level, count(*) FROM billflow_dev.ops.file_state GROUP BY ALL ORDER BY 1, 2;
SELECT delivery_id, status, reason FROM billflow_dev.ops.v_files_needing_action;
SELECT * FROM billflow_dev.ops.missing_files;
```

Exercises (write down what you expect before you run each):
1. Which files are not OK on the first run, and why? (Hint: the `venue` column and the `_002` copy.)
2. Approve `venue`: add it to `optional_columns` for orders in `contracts.py`, bump `version` to "2", redeploy, rerun. What happens to the held files, and to `contract_version`?
3. Delete one fundhouse file and its `.ctl` from the volume. Rerun. Which table tells you, and why could no per-file check see it?
4. Edit the count in one `.ctl`. Predict the status and the exact reason text.
5. Truncate a JSON file to half its size. It has no control file. How is it caught?
6. Overwrite one already-processed file with different content. What does bronze contain, and what does the manifest say?
7. Upload orders files up to 2026-11-13 only, run, then upload the rest and run again. Which task fails, with what error, and why does retrying not help?
8. Rerun the job with no changes. How many new rows appear in `ops.file_events`, and why?
9. Copy an existing fundhouse file (and its `.ctl`) into the NEXT day's folder under a new name. Predict the status (hint: same bytes, different business date).
10. Change one character of an already-processed file without changing its length, preserve its timestamp, rerun the job, then run it with `--verify-all`. Which run notices, and what does that tell you about metadata checks?
11. Run `release.py` on a held file with and without `--reason`. Then read that delivery's full history from `ops.file_events`.

## Ingestion docs

- [STEP4_FILE_CONTROL.md](docs/STEP4_FILE_CONTROL.md): file control design and 18 scenarios
- [STEP4B_FEED_REGISTRY.md](docs/STEP4B_FEED_REGISTRY.md): registry, completeness modes, families
- [STEP4C_LARGE_FILES_AND_FLEET.md](docs/STEP4C_LARGE_FILES_AND_FLEET.md): Spark inspector, fan-out job, settle window
- [INGESTION_STUDY_GUIDE.md](docs/INGESTION_STUDY_GUIDE.md): interview study guide with gap audit
- [END_TO_END_FILE_LIFECYCLE.md](docs/END_TO_END_FILE_LIFECYCLE.md): one file, every scenario, what happens to existing data
- [INTERVIEW_QUESTION_BANK_INGESTION.md](docs/INTERVIEW_QUESTION_BANK_INGESTION.md): architecture plus interviewer question bank
