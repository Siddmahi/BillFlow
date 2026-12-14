# BillFlow

A synthetic fund-billing lakehouse on Databricks. Upstream systems send daily, weekly and monthly feeds (csv, json, pipe-delimited txt, parquet) into an S3 landing zone. Databricks ingests them with Auto Loader, builds bronze, silver and gold tables in Unity Catalog, and produces two outputs: billed data in SQL tables and a fixed-width `.trn` billing file delivered to a third-party billing system.

Everything here is invented. No employer code, schemas, names or data.

- **Architecture and master checklist (A1 to D16):** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), living version in the [BillFlow architecture doc](https://claude.ai/artifact/NcW2eH27fDCMKnWHc9PvUj)

## Repo layout

| Path | What |
| --- | --- |
| `generator/generate.py` | Synthetic feed generator with injected anomalies and ground truth in `_truth/` |
| `src/billflow/sources.py` | One config entry per upstream source (format, glob, reader options, bronze table) |
| `src/billflow/bronze/ingest.py` | Auto Loader bronze ingestion, one stream per source |
| `sql/00_setup_catalog.sql` | Unity Catalog catalog, schemas and volumes |
| `databricks.yml`, `resources/` | Declarative Automation Bundle (formerly Asset Bundles): jobs as code |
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
3. Upload the feeds: `databricks fs cp -r data/landing dbfs:/Volumes/billflow_dev/landing/files`
4. Set your workspace host in `databricks.yml`, then `databricks bundle deploy -t dev` and `databricks bundle run billflow_bronze -t dev`.
5. Prove it worked:

```sql
SELECT _source, count(*) rows, count(DISTINCT _source_file) files,
       count_if(_rescued_data IS NOT NULL) rescued
FROM billflow_dev.bronze.fundhouse_txn GROUP BY _source;
```

6. Run the job again. Row counts must not change. Explain why (checkpoint, A11).
