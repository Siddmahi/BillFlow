# BillFlow architecture and Databricks DE master checklist

> **Authority note:** This file is retained as a Databricks/Data Engineer interview-topic checklist and historical target overview. The approved target architecture is now [`BILLFLOW_MASTER_ARCHITECTURE.md`](BILLFLOW_MASTER_ARCHITECTURE.md). If any architecture, source semantics or implementation sequencing in this checklist conflicts with the master specification, the master specification wins. See [`IMPLEMENTATION_GAP_ANALYSIS.md`](IMPLEMENTATION_GAP_ANALYSIS.md) for the current repository assessment.

Living version: [BillFlow architecture doc](https://claude.ai/artifact/NcW2eH27fDCMKnWHc9PvUj) · last synced 2026-12-14

## How to use this doc

BillFlow is a from-scratch, synthetic-data rebuild of a fund-billing pipeline: multi-format upstream feeds land in S3, Databricks turns them into billed data in Unity Catalog tables and a fixed-width `.trn` file for a third-party billing system. Every topic below is something you build, and something you can defend in an interview.

For each topic, know four things: where it lives in BillFlow, the standard practice, the mistake Copilot-style code usually makes, and the interview question it answers. Tick a topic only when you have built it and can explain the trade-off out loud in 60 seconds.

| Your real flow | BillFlow equivalent (synthetic) |
| --- | --- |
| Fund house, IMOS and other upstream systems | 4 fake sources: `fundhouse` (csv), `orders` (json), `positions` (pipe-delimited txt), `legacy_extract` (parquet) |
| Path 1: files straight to the billing S3 bucket | `s3://billflow-landing/<source>/<yyyy>/<mm>/<dd>/` (or a UC Volume on Free Edition) |
| Path 2: legacy system, DB, extract, Parquet, S3 | Small Postgres (or SQLite) staging DB, nightly extract job writing Parquet + a `_SUCCESS` manifest |
| Databricks pipelines and jobs | Lakeflow Declarative Pipeline for bronze/silver, Lakeflow Jobs for orchestration, all deployed with Asset Bundles |
| Processed billed data in SQL tables (silver) | `billflow.silver.*` and `billflow.gold.fct_billing_line`, `gold.billing_run` |
| `.trn` file to third parties | `gold.trn_outbox` + generator writing `BILLFLOW_<client>_<run_id>.trn` with header, detail, trailer, checksum |

No employer code, schemas, names or data go into this repo. Every field is invented.

## Target architecture

Four synthetic feeds land in one zone, flow through bronze, silver and gold, and nothing leaves (table or `.trn` file) until reconciliation passes.

```text
 Fund house (csv)   Orders (json)   Positions (pipe txt)   Legacy DB extract (parquet, path 2)
        \                |                 |                        /
         +---------------+-----------------+-----------------------+
                                   |
             Landing zone: S3 bucket / UC volume  (+ SHA-256 file manifest)
                                   |
   Bronze (Auto Loader) --> Silver (dedup, MERGE, SCD2, DQ) --> Gold (billing run, lines)
        |                          |                               |
   ops schema                 Quarantine                 Reconciliation gate
   (manifest, run log,        (reason code,              (trailer vs bronze vs gold;
    recon, delivery)           replay)                    mismatch blocks output)
                                                           /                \
                                              Billed data tables       .trn file + SHA-256
                                              (SQL, PII masked)        (idempotent delivery)

 Across all layers: Unity Catalog grants, masks, lineage, audit, secrets
                    Lakeflow Jobs, Declarative Automation Bundles + GitHub Actions, alerts, SLAs
```

The ops schema is the audit trail: which file arrived, which run used it, whether it reconciled, and whether the third party received the output.

- **bronze:** `fundhouse_txn`, `orders_txn`, `positions_txn`, `legacy_txn`
- **silver:** `transactions`, `dim_client` (SCD2), `dim_fee_schedule` (SCD2), `quarantine_transactions`
- **gold:** `billing_run`, `fct_billing_line`, `trn_outbox`
- **ops:** `file_events` (state: `file_state`), `run_log`, `recon_results`, `delivery_log`

## A. Ingestion and reliability

The rule for this layer: bronze is append-only, lossless and replayable. Every row carries its source file, file timestamp and ingest time.

| # | Topic | Where in BillFlow | Standard practice | Copilot-style mistake | Interview question |
| --- | --- | --- | --- | --- | --- |
| A1 | Multi-format ingestion (csv, json, txt, parquet) | One bronze table per source | One Auto Loader stream per source with explicit `cloudFiles.format` and options (header, delimiter, multiLine, encoding) | One generic reader with `inferSchema=true` for everything; pipe-delimited txt read as one column | How do you ingest 4 formats with one framework but per-source config? |
| A2 | Auto Loader | `bronze.*` tables | `cloudFiles` stream, `trigger(availableNow=True)` for batch-like runs, checkpoint per stream | `spark.read` over the whole folder each day, reprocessing everything | Why Auto Loader over `spark.read` or `COPY INTO`? |
| A3 | File notification vs directory listing | Landing bucket | Directory listing for low volume (default); file notification (SQS/SNS, or managed file events) for millions of files | Listing a bucket with millions of files every run, slow and costly | When do you switch to file notification mode, and what does it need in AWS? |
| A4 | Schema inference and evolution | csv/json sources | `cloudFiles.schemaLocation`, `schemaHints` for key columns, `schemaEvolutionMode=addNewColumns` | `inferSchema` on every run; a new column silently breaks or drops | What happens when upstream adds a column mid-month? |
| A5 | Rescued data | All bronze tables | Keep `_rescued_data`; alert when non-null; never drop bad rows silently | `mode=DROPMALFORMED` hides data loss | Where do type-mismatched values go and who sees them? |
| A6 | Duplicate files (file-level idempotency) | Landing + `ops.file_events` | Auto Loader tracks processed paths in its checkpoint; also hash content (`sha256`) into a manifest so a renamed re-send is caught | Trusting file name only; `cloudFiles.allowOverwrites=true` without thinking | Upstream re-sends the same file under a new name. What happens? |
| A7 | Record-level dedup | Silver | Business key + `row_hash`; `dropDuplicatesWithinWatermark` in streams, `MERGE` on key in batch | `distinct()` on the whole row, which misses re-sends with a new ingest time | File-level vs record-level dedup: why do you need both? |
| A8 | Late and out-of-order data | Transactions arriving after month close | Separate `event_date` from `ingest_ts`; bill by business date; late rows trigger an adjustment run, not an edit of a closed invoice | Partitioning by ingest date and billing on it | A trade for Nov 28 arrives Dec 3 after billing closed. What do you do? |
| A9 | Watermarks | Streaming dedup and aggregations | `withWatermark(event_ts, '3 days')` sized from measured lateness | No watermark, state grows forever; or too short, late rows dropped silently | What does a watermark bound, and what happens to data later than it? |
| A10 | Network outages and retries | S3 reads, legacy extract, `.trn` delivery | Job task retries with backoff, idempotent tasks, timeouts; SFTP/API delivery retried with the same file id | `try/except: pass`, or retrying a non-idempotent write and doubling data | A task fails halfway through a write. Why is a retry safe in your design? |
| A11 | Checkpoints and exactly-once | Every stream | One checkpoint per stream, never shared; Delta sink gives exactly-once; `foreachBatch` writes made idempotent with `txnAppId` / `txnVersion` or MERGE | Deleting checkpoints to fix errors, which reprocesses or skips data | How does Structured Streaming achieve exactly-once into Delta? |
| A12 | Path 2: legacy DB extract | `legacy_extract` source | Extract writes to a temp prefix then a `_SUCCESS` marker; Databricks reads only completed batches; extract is watermarked on `updated_at` | Reading partial files while the extract is still writing | How do you avoid reading a half-written extract? |
| A13 | Backfills and reprocessing | Any layer | Bronze is the replay source; rebuild silver with a parameterised job for a date range; `replaceWhere` for partition overwrite | Ad hoc notebooks that overwrite whole tables | Silver logic had a bug for 3 weeks. How do you fix history safely? |

## B. Transformation, quality and reconciliation

The rule for this layer: silver is conformed, deduplicated truth; gold is what the business and the `.trn` file read. Nothing gets billed unless it reconciles.

| # | Topic | Where in BillFlow | Standard practice | Copilot-style mistake | Interview question |
| --- | --- | --- | --- | --- | --- |
| B1 | Medallion layers | `bronze`, `silver`, `gold`, `ops` schemas | Bronze raw + metadata, silver typed/deduped/conformed, gold billing facts and outputs; `ops` for manifests and audit | Business logic in bronze, or gold reading bronze directly | What belongs in each layer, and why not skip silver? |
| B2 | MERGE (upsert) | `silver.transactions` | `MERGE` on business key with `WHEN MATCHED AND src.row_hash <> tgt.row_hash`; dedup the source first | MERGE with duplicate source keys, which fails or double-updates | Why does MERGE fail with multiple source rows matching one target row? |
| B3 | SCD Type 2 | `silver.dim_client`, `silver.dim_fee_schedule` | `effective_from`, `effective_to`, `is_current`; or Lakeflow `AUTO CDC ... STORED AS SCD TYPE 2` | Overwriting the fee rate, so old invoices can no longer be reproduced | A client's fee rate changed on the 15th. How do you bill the month correctly? |
| B4 | Data quality expectations | Declarative pipeline | `EXPECT ... ON VIOLATION DROP ROW / FAIL UPDATE` tiered by severity; metrics in the event log | Asserts in notebooks that stop the job with no record of what failed | Warn vs drop vs fail: which for a null account id, a negative fee, a bad date? |
| B5 | Quarantine | `silver.quarantine_transactions` | Failed rows go to a quarantine table with reason code; fixed rows replayed | Dropping bad rows; no way to replay | How does a quarantined row get billed once it is fixed? |
| B6 | Reconciliation and control totals | `ops.recon_results` | Compare source trailer counts and amount totals vs bronze vs silver vs gold per file and per run; block `.trn` generation on mismatch | No recon, so missing data shows up as a client complaint | Prove that every transaction received was billed exactly once. |
| B7 | Billing calculation | `gold.fct_billing_line` | Pure, tested functions; `DECIMAL(38,6)` for money; explicit rounding rule (half-even) applied once at the line level | `double` for money; rounding at every step | Why never float for money, and where do you round? |
| B8 | Billing runs and idempotency | `gold.billing_run` | Each run has `run_id`, period, status; re-running a period produces the same output (deterministic) | Re-run appends a second set of invoice lines | How do you make a monthly billing run safely re-runnable? |
| B9 | Adjustments | Late data after close | New `adjustment` lines in the next run referencing the original run; closed periods immutable | Updating closed invoice rows in place | How do you correct an already-sent bill? |

## C. Performance and cost

The rule here: measure first in the Spark UI and query profile, then tune. Generate a 50M-row month to make these problems real.

| # | Topic | Where in BillFlow | Standard practice | Copilot-style mistake | Interview question |
| --- | --- | --- | --- | --- | --- |
| C1 | AQE (adaptive query execution) | Silver joins, gold aggregations | On by default; know its three jobs: coalesce shuffle partitions, switch sort-merge to broadcast join at runtime, split skewed partitions | Hard-coding `spark.sql.shuffle.partitions=200` and disabling AQE | Name the three things AQE does and when each kicks in. |
| C2 | Data skew | One giant fund or client dominates transactions | Spot it in the Spark UI (one long task); AQE skew join, then salting or isolating the hot key | Adding more workers, which does not help a single hot task | One task runs 40 minutes, the rest 10 seconds. Diagnose and fix. |
| C3 | Joins and broadcast | Transactions joined to `dim_client`, `dim_fee_schedule` | Broadcast small dims; filter before join; check the physical plan | `collect()` to the driver, or cross joins from a bad key | When is a broadcast join wrong? |
| C4 | Partitioning | Large fact tables only | Partition only big tables (roughly 1 TB+) on a low-cardinality column; otherwise use clustering | Partitioning by `client_id` or by day on small tables, creating thousands of tiny files | Why is over-partitioning a problem on Delta? |
| C5 | Z-order vs liquid clustering | `silver.transactions`, `gold.fct_billing_line` | Liquid clustering (`CLUSTER BY`) for new tables, keys changeable later; Z-order is the older approach | Z-ordering on a partition column, or on 6 columns | Liquid clustering vs partitioning + Z-order: trade-offs? |
| C6 | Small files | Many small upstream files per day | Optimized writes and auto compaction, `OPTIMIZE`, predictive optimization on UC managed tables | Running streams with tiny triggers and never compacting | Where do small files come from and how do you fix them? |
| C7 | OPTIMIZE and VACUUM | All Delta tables | Scheduled or predictive; `VACUUM` keeps 7 days by default and limits time travel | `VACUUM RETAIN 0 HOURS`, which breaks time travel and running readers | What does VACUUM remove, and what can it break? |
| C8 | Caching | Repeated reads of dims | Rely on disk cache on Photon/SSD; `cache()` only for reuse inside one job, then unpersist | `cache()` everywhere | When does `.cache()` hurt? |
| C9 | Photon | SQL-heavy silver and gold | Turn on for SQL/DataFrame workloads; check the query profile for non-Photon operators (Python UDFs) | Python UDFs for simple logic, which block Photon and vectorisation | Which workloads benefit from Photon, which don't? |
| C10 | Compute choice and cost | Jobs, pipelines, ad hoc SQL | Serverless jobs or job clusters for production, SQL warehouse for BI; never all-purpose clusters for scheduled jobs; tags and cluster policies; budgets | Scheduled jobs on an always-on all-purpose cluster | Serverless vs job cluster vs all-purpose: how do you choose? |

## D. Governance, orchestration, DevOps, output file and DR

| # | Topic | Where in BillFlow | Standard practice | Copilot-style mistake | Interview question |
| --- | --- | --- | --- | --- | --- |
| D1 | Unity Catalog hierarchy | Catalogs `billflow_dev`, `billflow_prod`; schemas `bronze`, `silver`, `gold`, `ops` | Catalog per environment, schema per layer, managed tables by default | One catalog, `hive_metastore`, or hard-coded catalog names in code | How do you separate dev and prod in Unity Catalog? |
| D2 | Volumes and external locations | Landing files, `.trn` outbox | Storage credential + external location over S3; external volume for raw files; never mount points | DBFS mounts and access keys in notebooks | Volume vs external table vs managed table? |
| D3 | Grants and least privilege | Groups `billflow_engineers`, `billflow_analysts`, service principal for jobs | Grant to groups, not users; `USE CATALOG`, `USE SCHEMA`, `SELECT` only where needed; jobs run as a service principal | Everything owned by a personal user; jobs run as you | Who owns production tables, and why not a person? |
| D4 | Row and column security, PII masking | `client_name`, `account_number`, `tax_id` | Column masks and row filters (UC functions), or ABAC tag-based policies; tag PII columns | Copying data into a separate masked table | How do you let analysts query billing data without seeing account numbers? |
| D5 | Audit and lineage | All tables | UC lineage graph; system tables (`system.access.audit`, `system.billing.usage`); Delta history | Custom audit logging nobody reads | Show which jobs wrote this gold table and who read it last week. |
| D6 | Jobs and workflows | `billflow_daily`, `billflow_monthly_billing` | Multi-task job with dependencies, file-arrival or table-update triggers, task values, retries, timeouts, run-as service principal | One giant notebook; cron in a VM | How do you trigger billing only after all 4 feeds landed and reconciled? |
| D7 | Lakeflow Declarative Pipelines | bronze + silver | Declarative tables and flows, expectations, `AUTO CDC` for SCD2, event log monitoring; know when to stay in plain jobs | Mixing imperative side effects (writes to files) inside a pipeline | When would you not use a declarative pipeline? |
| D8 | Declarative Automation Bundles (Asset Bundles) | `databricks.yml` | Jobs, pipelines and permissions as code; `dev` and `prod` targets; `bundle validate`, `deploy`, `run` | Clicking jobs together in the UI, no history | How do you promote a job from dev to prod? |
| D9 | CI/CD | GitHub Actions | PR runs lint + unit tests + `bundle validate`; merge to main deploys dev; tag or approval deploys prod | Deploying from a laptop | Walk me through your CI/CD pipeline. |
| D10 | Testing | `tests/` | Unit tests for pure transforms with local PySpark; integration tests on a small fixture dataset; data tests (expectations) in prod | No tests; logic only testable on a cluster | How do you unit test a Spark transformation? |
| D11 | Observability and alerting | `ops.run_log`, pipeline event log, SQL alerts | Row counts, latency, recon status, rescued-data counts on a dashboard; SQL alerts and job failure notifications | Only email-on-failure; silent partial loads go unnoticed | A job succeeded but loaded 0 rows. How would you know? |
| D12 | SLAs and freshness | Daily feeds by 06:00, billing on business day 2 | Freshness checks per source, expected-file calendar, job duration alerts | No idea which file is late until billing is wrong | Upstream file did not arrive. What happens and who is told? |
| D13 | `.trn` fixed-width file | `gold.trn_outbox` → `/Volumes/.../outbox/` | Spec-driven layout (field, start, length, pad, type); header (H), details (D), trailer (T) with record count and amount total; single file via `coalesce(1)` only at the end on small data, or write from the driver | String concatenation scattered in code; no spec; trailer counted before filters | How do you guarantee the trailer matches the details? |
| D14 | Checksums and idempotent delivery | Outbox + `ops.delivery_log` | SHA-256 sidecar; deterministic file name from `run_id`; write temp then rename; delivery log with status; resend same bytes on retry | New file name on every retry, so the third party bills twice | The SFTP upload timed out. Did the client get billed? How do you know? |
| D15 | Secrets | Delivery credentials, DB password | Databricks secret scopes (or AWS Secrets Manager), `dbutils.secrets.get`; never in code or bundle files | Keys in notebooks and git history | Where do credentials live, and how does a job read them? |
| D16 | Disaster recovery | Whole platform | Code in git + bundles redeploy everything; Delta time travel and `RESTORE`; `DEEP CLONE` of critical tables to another region; S3 versioning; replay from bronze; documented RPO/RTO | No plan; assuming S3 durability equals DR | Region goes down on billing day. What is your RPO and RTO and how do you meet it? |

## Build order

Build in this order; each step ends with something you can demo and a topic ID you can now defend. Steps 1 to 9 are the Databricks interview core; 10 to 19 make it top-tier.

Start on Databricks Free Edition (serverless, Unity Catalog, volumes, at no cost). Move to an AWS-backed workspace only for steps that need your own S3, external locations and file notification mode (A3, D2).

1. **Generate synthetic feeds locally.** Run `python -m generator.generate` and inspect the 4 sources, the trailers and the injected anomalies (duplicate file, late rows, bad rows, new column). Topics: A1.
2. **Create Unity Catalog objects.** Run `sql/00_setup_catalog.sql`: catalog, `bronze`/`silver`/`gold`/`ops` schemas, landing and outbox volumes. Topics: D1, D2.
3. **Bronze ingestion with Auto Loader.** Upload the landing files, run `src/billflow/bronze/ingest.py` for all 4 sources, check `_source_file`, `_rescued_data`, then run it again and prove zero new rows. Topics: A2, A4, A5, A11.
4. **File manifest and duplicate-file detection.** Hash each file into `ops.file_events`; prove the renamed re-send is flagged. Topic: A6.
5. **Silver transactions.** Type, conform, dedup on business key, MERGE, quarantine bad rows. Topics: B1, B2, B5, A7.
6. **SCD2 dimensions.** `dim_client`, `dim_fee_schedule`; bill a mid-month rate change correctly. Topic: B3.
7. **Gold billing run.** `fct_billing_line`, `billing_run`, decimal money, deterministic re-runs. Topics: B7, B8.
8. **Reconciliation gate.** Trailer vs bronze vs silver vs gold control totals; block output on mismatch. Topic: B6.
9. **`.trn` file and delivery.** Spec-driven fixed-width writer, header/trailer, SHA-256 sidecar, delivery log, idempotent retry. Topics: D13, D14.
10. **Lakeflow Declarative Pipeline.** Port bronze and silver; add expectations and `AUTO CDC` SCD2. Topics: D7, B4.
11. **Jobs and bundles.** Multi-task job with dependencies, retries, file-arrival trigger; `dev` and `prod` targets. Topics: D6, D8.
12. **Tests and CI.** pytest for transforms and the `.trn` writer; GitHub Actions running lint, tests, `bundle validate`. Topics: D9, D10.
13. **Governance.** Groups, grants, service principal, PII column masks, row filters, lineage and audit queries. Topics: D3, D4, D5, D15.
14. **Observability and SLAs.** Run log, freshness checks, dashboard, SQL alerts. Topics: D11, D12.
15. **Performance lab.** Generate 50M rows with a hot client; measure AQE, skew, broadcast, liquid clustering, OPTIMIZE, Photon on and off. Topics: C1 to C10.
16. **Late data, outages, backfills.** Late-arrival adjustments, watermark tuning, a simulated failure mid-write, a 3-week backfill. Topics: A8, A9, A10, A13, B9.
17. **Legacy path 2.** Postgres staging DB, incremental extract to Parquet with `_SUCCESS` marker. Topic: A12.
18. **AWS-backed features.** Own S3 bucket, external location, file notification mode. Topics: A3, D2.
19. **DR drill and interview stories.** DEEP CLONE, RESTORE, replay from bronze; write a 2-minute STAR story per section A to D. Topic: D16.
