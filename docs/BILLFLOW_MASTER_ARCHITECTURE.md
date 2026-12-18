# BillFlow — Master Architecture & Implementation Specification

**Version:** 1.0  
**Status:** Approved architecture baseline; implementation not yet certified  
**Purpose:** Single source of truth for architecture, implementation, review and interview preparation.

> This document describes the agreed target architecture. It does not claim every component is already implemented. Inspect the repository and classify each capability as implemented, partial, planned, blocked or not applicable.

## 1. Project objective

BillFlow is a synthetic financial billing data platform using AWS, Databricks, Apache Spark/PySpark, Delta Lake, Unity Catalog, Python and SQL. It receives multiple upstream feeds, validates and ingests them, applies source-specific processing semantics, maintains trusted Silver data, and produces Gold billing/reconciliation outputs and downstream billing files.

All source data, schemas, names and examples are synthetic. Do not introduce employer code, data or confidential schemas.

The platform must demonstrate reliable ingestion, lineage, data quality, idempotency, CDC, historical corrections, recovery, orchestration, observability, governance, CI/CD and performance engineering.

## 2. Technology direction

- Cloud/object storage: AWS and Amazon S3.
- Data platform: Databricks.
- Processing: Apache Spark and PySpark.
- Table format: Delta Lake.
- Governance: Unity Catalog.
- File ingestion: Auto Loader where appropriate; use a suitable batch reader where it is not the right fit.
- Orchestration: Databricks Workflows / Lakeflow Jobs.
- Code: Python, PySpark and SQL.
- Version control/CI: GitHub and GitHub Actions.
- Deployment: Databricks Asset Bundles.

Do not add technologies for appearance. Recommend additional services only to solve an explicit requirement.

## 3. Source systems and processing contracts

There are three deliberately different processing patterns. Common ingestion infrastructure must not force common downstream semantics.

### 3.1 WINS — dependency-group processing

WINS consists of mandatory file subfeeds such as `WINS_1`, `WINS_2` and `WINS_3`. They can arrive at different times. All configured mandatory members for the same business date and processing scope must be validated and ingested into Bronze before the WINS group can be processed.

**Schedule and late delivery**
- Perform the initial readiness evaluation at 2:00 PM.
- If any mandatory delivery is absent, invalid or not yet ingested, do not process partial data and do not publish partial Silver output.
- Send an escalation email identifying the business date and missing/invalid feed(s).
- Continue readiness checks until the configured end-of-day (EOD) deadline.
- Reevaluate on newly arrived/ingested deliveries when practical; a configurable polling interval is also acceptable.
- Start processing as soon as all required deliveries are eligible, even if this is after 2 PM but before EOD.
- If EOD is missed, mark the business date unresolved and escalate. Do not silently publish incomplete results.
- 2 PM, EOD and polling interval are configuration, not hardcoded application constants.
- Readiness checks query control metadata; they must not scan all Bronze records or hold a Spark cluster open just to poll.

Suggested states include `WAITING`, `SLA_BREACHED`, `WAITING_FOR_UPSTREAM`, `READY`, `PROCESSING`, `COMPLETED`, `FAILED` and `EOD_UNRESOLVED`. Define valid transitions explicitly.

**Readiness rules**
1. A delivery exists for the correct business date and group/scope.
2. It passed all applicable file validation.
3. It was successfully ingested into Bronze.
4. It is not rejected, duplicate-ineligible or superseded.
5. It is the currently approved delivery version.

Never read all WINS Bronze data indiscriminately. Read only the exact approved deliveries selected for the WINS business date/group and record their delivery IDs.

**Full corrected delivery**

A corrected WINS delivery is a full replacement for that feed and business date, not a delta.
- Preserve original delivery bytes and history.
- Register the correction as a new delivery with a new delivery ID and checksum.
- Validate and ingest it independently.
- Mark the prior delivery as superseded for the applicable feed/date scope.
- Rebuild the complete WINS business-date result using the currently approved WINS_1, WINS_2 and WINS_3 delivery versions.
- Validate the complete rebuilt result before publication.
- Replace only the affected business date in the Silver WINS table.
- Record the reprocessing request, run, exact inputs and resulting publication/Delta commit metadata.
- Other business dates must remain unchanged.
- A failed rebuild must not destroy the previously published valid result.
- Never delete Auto Loader checkpoints to force historical reprocessing.

Use a scoped Delta publication method such as `replaceWhere` where its preconditions are satisfied. Include checks preventing accidental empty or incorrectly scoped replacement.

### 3.2 IMOS — independent feed processing

IMOS feeds are independent. Each feed has its own delivery, validation, ingestion, checkpoint, processing run, idempotency and recovery lifecycle.

A failed or late IMOS feed must not block another independent IMOS feed. Do not create a global IMOS readiness gate.

Select each feed's Silver write strategy based on its actual business key, update semantics and correction behaviour. Do not assume all IMOS feeds use the same MERGE/overwrite strategy without establishing those semantics.

### 3.3 Legacy SQL — CDC Parquet replication

Legacy SQL is responsible for generating/capturing its CDC and exporting CDC events as Parquet. Databricks does not capture or calculate CDC; it validates, ingests and applies the supplied changes.

**Confirmed CDC contract**
- Parquet files contain CDC events (not full snapshots).
- Events include inserts, updates and deletes.
- Each source table has a monotonically increasing sequence/version.
- The sequence is per source table, not globally unique across all tables.

Required source contract fields: source table identifier, primary/business key, operation (`INSERT`, `UPDATE`, `DELETE`), monotonically increasing per-table sequence/version, extraction/batch identifier, stable event identifier where available, and required source metadata.

**CDC apply**
1. Validate Parquet file and CDC contract.
2. Persist events in Bronze with delivery lineage.
3. Validate keys, operation types and sequence values.
4. Detect duplicates.
5. Establish deterministic order, including multiple changes for one key in a batch.
6. Apply inserts/updates to the matching Silver replica table using an appropriate Delta MERGE strategy.
7. Apply deletes.
8. Advance the committed table watermark only after the corresponding changes have committed successfully.
9. Record exact input deliveries and processing run.

Maintain both record-level last-applied ordering metadata (or equivalent) to prevent stale events overwriting newer record state, and a table-level committed source watermark.

Do not treat the maximum observed sequence as proof of contiguous successful application. Detect gaps and define a recovery policy. If the upstream contract permits sequence gaps, document that guarantee explicitly. A failed application must not advance the committed watermark prematurely. Replaying events must be idempotent. Silver represents the latest replicated source-table state, not merely an event log. Do not truncate/reload the target for each CDC delivery.

## 4. Common ingestion control plane

Build reusable common components for:
1. Feed registry.
2. Versioned schema contracts.
3. Delivery/file manifest.
4. Durable preservation of every received delivery.
5. File-level validation.
6. Duplicate detection.
7. Immutable raw-delivery archive.
8. Validated/accepted archive promotion.
9. Ingestion engine(s).
10. Independent checkpoints per ingestion stream.
11. Bronze persistence.
12. Ingestion event history.
13. Retry/failure classification.
14. Alerting.

Separate common technical concerns from source-specific business processing. Adding a feed should primarily require metadata/configuration and, when necessary, a source-specific processing implementation—not a rewrite of the common ingestion engine.

**Non-negotiable preservation invariant:** every complete delivery received from upstream must be durably preserved byte-for-byte before validation can reject it or before the upstream sender is told it can delete its copy. Invalid, empty, corrupt, duplicate, late and corrected deliveries are all retained and traceable.

## 5. Landing and storage

Use S3 as the primary cloud landing design and support Unity Catalog Volumes where appropriate.

Use separate logical locations for receipt, preservation and ingestion eligibility:

- **Landing/incoming:** transient receipt area where files first arrive.
- **Raw archive:** immutable, byte-for-byte copy of every completed delivery, whether valid or invalid.
- **Accepted archive:** immutable copy/object reference for deliveries that passed validation and are approved for trusted Bronze ingestion. Auto Loader watches only this location.
- **Quarantine:** operational classification and evidence for rejected deliveries. It may reference the raw archive object rather than creating another copy; never move/delete the only preserved copy.
- **Operational:** manifests and reports if needed.

Illustrative logical layout:

    s3://billflow-data/
      landing/incoming/<source>/<feed>/<arrival-id>/<original-file>
      archive/raw/<source>/<feed>/<business-date>/<delivery-id>/<original-file>
      archive/accepted/<source>/<feed>/<business-date>/<delivery-id>/<original-file>
      quarantine/<source>/<feed>/<delivery-id>/validation-report.json
      operational/manifests/
      operational/reports/

The exact physical paths and naming contract must be confirmed during implementation design. The key architectural requirement is that raw archive and accepted archive are separate prefixes/buckets/locations with distinct access and lifecycle policies. Auto Loader must never watch the raw archive, incoming landing or quarantine location.

### Mandatory delivery lifecycle

1. Detect a delivery and assign a stable delivery_id (one ID per received delivery event, not per filename or content).
2. Establish that the upstream object is complete before treating it as a delivery. Prefer a documented upstream completion protocol: upload to a temporary key and publish/rename a ready object, or publish a completion manifest/marker after the data object is complete. For S3 multipart uploads, process only after completion. Do not inspect/copy a file while upstream may still be writing it.
3. Copy the completed object into its unique raw-archive key without transforming bytes. Record source key/version, raw archive URI, byte size, checksum and receipt metadata.
4. Verify the archived object (at minimum size and checksum against the received object where available).
5. Only after durable raw preservation is confirmed may validation begin and the sender be acknowledged that BillFlow has safely received the delivery.
6. Validate the raw archived object, not a mutable landing path.
7. If valid, publish/promote it to the separate accepted-archive location. Promotion must be idempotent and must not overwrite an earlier delivery.
8. Auto Loader watches only accepted archive. Ingested Bronze rows retain delivery_id and archive URI lineage.
9. If invalid, keep the raw archive untouched, store validation evidence and mark the delivery quarantined/rejected. Do not copy it to accepted archive and do not expose it to trusted Bronze.
10. If raw archival fails, do not validate or promote. Keep the source delivery available, mark preservation as pending/failed, retry the archival operation and alert operations. Do not acknowledge successful receipt until durable preservation is verified.

### Immutability and duplicate rules

- Never overwrite or delete an existing raw-archive delivery object as part of normal processing.
- Use unique delivery paths/IDs so two arrivals with the same filename are both preserved.
- Enable S3 versioning and/or use unique immutable object keys; evaluate S3 Object Lock only if retention/compliance requirements justify it.
- Preserve source object version/ETag where useful, but do not treat ETag as a universal content checksum.
- Store a cryptographic checksum such as SHA-256 for content identity. Compute it using chunked/streaming reads for large files.
- A duplicate-content arrival is still a received delivery and must be preserved and recorded; policy may prevent a second Bronze ingestion, but it must not erase the arrival evidence.
- A corrected delivery always receives a new delivery ID and raw-archive object. Link it to the prior delivery and business scope; never replace the original bytes.
- Business date is distinct from arrival date. File identity is distinct from delivery identity.
- Maximum file size is configured per feed.
- Retention and access policies must preserve rejected and superseded deliveries for the agreed audit period.

The raw archive is the system of record for what upstream actually delivered. The accepted archive is an ingestion queue/eligibility zone, not the only archive.

## 6. File validation and quarantine

Common technical validation includes delivery existence/discoverability, file size and per-feed limit, empty and header-only detection (both always failures), format/readability, corruption, required/invalid columns, data types and nullability, schema contract compatibility/version, duplicate delivery/content detection, and business-date extraction/validation.

Do not add transaction-level control totals or CT validation in Databricks; upstream Legacy SQL handles its own control processes.

Invalid deliveries must not be promoted into trusted Bronze. Preserve original bytes in landing/archive/quarantine according to retention policy, persist validation results, mark the delivery rejected/quarantined, record actionable reasons, notify upstream/operations and await a corrected new delivery.

Failure classes:
- Infrastructure/transient failure: bounded retry with backoff.
- Invalid source data: quarantine and escalate; do not retry-loop.
- Late/missing delivery: wait until configured deadline and escalate.
- Corrected delivery: new delivery identity, full validation and independent ingestion.

## 7. Metadata/control-plane tables

Design and document concrete schemas, keys, constraints, state transitions and indexing/partitioning considerations before coding.

- `feed_registry`: feed identity, source system/type, format, processing mode/group, mandatory flag, schema contract, per-feed size limit, business-date rule, deadlines/poll interval, checkpoint path, Bronze/Silver targets and enabled flag.
- `feed_schema_contracts`: feed, contract version, expected columns/types/nullability/required fields, compatibility policy, effective date and active status.
- `delivery_manifest`: `delivery_id`, `feed_id`, original filename, source landing key/version, raw archive URI, accepted archive URI (nullable until approved), checksum, size, business date, received timestamp, delivery version, schema contract version, preservation status, validation status, ingestion status, superseded relationship and error details. Filenames are not stable primary identity. Preserve the raw archive URI for every delivery, including rejected ones.
- `file_validation_results`: delivery ID, validation rule, result, failure reason, contract version and validation timestamp.
- `ingestion_events`: append-oriented operational history of discovery, validation, quarantine, ingestion, failure, retry and completion.
- `processing_runs`: processing run ID, source/group/table type, processing scope, business date where applicable, normal/reprocess type, status, timestamps, attempt and reprocessing request.
- `processing_run_inputs`: relational mapping of each run to exact consumed delivery IDs and versions. A run can consume multiple deliveries; do not substitute a packed filename array.
- `reprocessing_requests`: request ID, source/group/table, business date/scope, reason, requested delivery versions, requester/approval where applicable, execution state and resulting run.
- `cdc_watermarks`: per Legacy source table, committed sequence, run ID, commit timestamp and batch reference.
- `processing_publications`: successfully published output metadata, scope, processing version and Delta commit/transaction reference where available.

Use stable IDs such as `feed_id`, `delivery_id`, `processing_run_id` and `reprocessing_request_id`. Model file identity, delivery identity and processing identity separately.

## 8. State model

Delivery lifecycle and business processing lifecycle are separate state machines.

Model preservation, validation and ingestion as distinct status dimensions so one status cannot hide whether bytes were safely retained. Suggested preservation states: `DISCOVERED -> PRESERVATION_PENDING -> PRESERVED`, with `PRESERVATION_FAILED` retry/escalation. Only after `PRESERVED` may validation start. Suggested validation states: `NOT_STARTED -> VALIDATING -> VALIDATED` or `REJECTED/QUARANTINED`. Only `VALIDATED` deliveries may be promoted to accepted archive. Ingestion states then progress through `NOT_INGESTED -> INGESTING -> INGESTED -> CONSUMED`, with retryable failures as appropriate. Duplicate and superseded are eligibility/business attributes, not reasons to delete or omit raw preservation. Define and enforce allowed transitions.

Suggested WINS processing states: `WAITING -> READY -> PROCESSING -> VALIDATING -> PUBLISHING -> COMPLETED`, with `SLA_BREACHED`, `BLOCKED`, `FAILED`, `REPROCESS_REQUESTED` and `EOD_UNRESOLVED` outcomes as appropriate.

Do not put delivery and business-processing semantics into one status column.

## 9. Bronze layer

Bronze preserves source records and delivery lineage for replay. Use appropriate metadata such as `_delivery_id`, `_feed_id`, `_source_file_name`, `_source_file_path`, `_business_date`, `_ingested_at`, `_schema_contract_version` and source-record identifier where available.

Legacy Bronze must retain CDC operation and sequence fields. Choose source-specific Bronze tables or shared structures based on source schema and query/replay requirements. Do not force unrelated schemas into one universal table. Evaluate raw payload preservation per format; do not assume every file must be binary.

Every Bronze record must be traceable to its delivery.

## 10. Silver layer

- **WINS:** one large Delta table containing all retained business dates. A corrected feed causes a full rebuild of the complete WINS group for that date, followed by scoped replacement of only that date. Validate before publication. Preserve other dates and the prior valid result on failure.
- **IMOS:** independently maintained Silver outputs per feed using documented data semantics and an idempotent write strategy.
- **Legacy:** latest replica state maintained using CDC INSERT/UPDATE/DELETE semantics, per-table sequence ordering and committed watermarks.

Delta transactions are atomic at the table level. Do not claim a transaction is atomic across multiple Delta tables. WINS currently publishes to one Silver table, so do not design unnecessary multi-table publication machinery.

## 11. Gold and downstream outputs

Gold contains billing-ready, reporting and reconciliation datasets derived from trusted Silver. WINS Gold processing supports business-date filtering/aggregation. Final calculations must come from defined synthetic business rules, not invented assumptions.

Future target outputs include billing SQL tables, reconciliation datasets, fixed-width `.trn` files and downstream third-party delivery. Keep planned outputs clearly labelled until implemented and tested.

## 12. Checkpoints, idempotency and reprocessing

Keep distinct: Auto Loader checkpoint (ingestion progress), delivery manifest (file/delivery lifecycle), processing run (business processing execution and inputs), CDC watermark (committed source-table sequence), and reprocessing request (historical scope/reason).

Never delete checkpoints to reprocess business data. Silver failures should generally reuse Bronze data. Reprocessing must be scoped, idempotent and auditable. Repeated runs must not create duplicate or inconsistent results. Every run records exact input delivery IDs/versions.

## 13. Orchestration

Use Databricks Workflows / Lakeflow Jobs. WINS: per-feed ingestion, 2 PM readiness check, escalation, continued checks until configurable EOD and trigger group processing immediately when all required feeds become ready. IMOS: independent ingestion and processing. Legacy: CDC ingestion and table-specific apply. Reprocessing: parameterised source/group/table and date/scope workflow with explicit approved delivery versions.

Configure concurrency, retry and resource policies per workload. Distinguish job concurrency, task concurrency, Spark parallelism and file-processing concurrency.

## 14. Observability and alerting

Track file arrival delay, validation failures, ingestion latency/volume, processing duration/failure rate, reprocessing counts, CDC lag and sequence gaps, watermark progression, Silver publication status, WINS 2 PM SLA breaches and EOD unresolved deliveries.

Alerts include source, feed, business date, missing/invalid delivery, actionable reason, delivery ID and processing run ID when available. Preserve operational state-change history.

## 15. Security and governance

Use Unity Catalog. Design development/production catalogs, schemas/volumes, external locations, storage credentials, service principals, least privilege, approved secret management, encryption in transit/at rest, retention and audit logging. Never hardcode credentials or tokens.

## 16. Performance and scalability

Evaluate Spark partitions, shuffle, skew, AQE, broadcast joins, salting only when justified, file sizing, small-file management, Delta optimization, data skipping, partition pruning, liquid clustering where appropriate, incremental processing, parallel ingestion, cluster sizing and workload isolation.

Do not automatically partition every table by date. Decide based on data volume, cardinality, filters, file sizes and write/query patterns. Benchmark before claiming performance improvement. Explain physical execution implications.

## 17. Testing

Automated tests must cover:

- **Preservation and file validation:** every received file (valid, invalid, empty, corrupt, duplicate, late and corrected) is preserved byte-for-byte with a unique delivery ID; raw archive checksum/size verification; archival failure blocks validation/promotion; empty/header-only, corrupt, invalid schema/column/type and oversized files are rejected; rejected files never appear in accepted archive or trusted Bronze; duplicate arrivals are retained even when ingestion is deduplicated; corrected delivery is a new immutable object and does not overwrite the original.
- **WINS:** all feeds ready, missing/invalid feed, 2 PM breach, late arrival before EOD, EOD unresolved, corrected historical delivery, full-date rebuild, other dates unchanged, failed replacement preserving previous valid data.
- **IMOS:** independent success/failure, one failure not blocking another, retry and historical reprocessing.
- **Legacy CDC:** insert/update/delete, duplicate events, multiple changes per key, out-of-order events, sequence gaps, failed batch, watermark recovery and replay.
- **Platform:** job failure/retry, checkpoint recovery, Bronze replay, Silver publication failure, concurrent execution and audit completeness.

Use pytest and appropriate Spark/local/integration testing. A happy-path notebook run is not sufficient evidence.

## 18. CI/CD and deployment

Use GitHub Actions and Databricks Asset Bundles with environment-specific configuration, automated tests, lint/static checks, deployment validation, secure production credentials and controlled promotion. Keep environment settings out of business logic.

## 19. Implementation and mentoring contract

1. **Inspect before changing.** Repository: `https://github.com/Siddmahi/BillFlow.git`. Inspect README, docs, source, tests, configs, resources and CI before proposing changes.
2. **Report actual state.** Classify capabilities as implemented, partial, planned, blocked or not applicable. Never claim a feature is implemented without verifying code and tests.
3. **Preserve valid work.** Reuse working code; propose the smallest sound changes to align it with this target.
4. **Architecture before code.** For each major phase, explain requirements, components, data flow, Spark/Databricks concepts, failure modes and acceptance criteria. Get approval before material architecture changes.
5. **Teach rather than just generate.** The learner has approximately ten years of .NET experience and is transitioning into Data Engineering. Explain what/why/how, alternatives, trade-offs, internals, performance and interview explanations.
6. **Review strictly.** Challenge hardcoding, unsafe Delta writes, non-idempotency, incorrect checkpoint use, uncontrolled schema evolution, inefficient Spark plans, missing observability/tests, unbounded concurrency and incorrect CDC.
7. **Implement incrementally.** Each phase includes design, code, tests, documentation, review and interview questions. Do not generate the entire platform in one step.
8. **Do not disguise assumptions as facts.** Identify unconfirmed source contracts, business keys, volume, SLAs and semantics. Recommend a standard approach and seek a focused decision where needed.
9. **Separate target from implementation.** Maintain a clear implemented/partial/planned/blocked record.
10. **Do not change confirmed architecture decisions silently.** Explain the reason and obtain approval.

## 20. Interview objective

BillFlow is the primary practical project for Databricks/Data Engineer interviews. Connect implementation to ingestion architecture, medallion layers, Auto Loader, Delta, Unity Catalog, Spark execution, jobs/stages/tasks, partitions, transformations, shuffles, joins, aggregations, skew, AQE, deduplication, CDC, idempotency, schema evolution, reprocessing, data quality, orchestration, performance, fault tolerance, monitoring, CI/CD and governance.

After each phase, conduct realistic interview questions and strictly evaluate answers. The goal is to independently design, implement, debug and defend the platform.

## 21. Deferred study backlog

Keep this backlog for dedicated study after mastering BillFlow. Revisit an individual topic earlier only when required by a project implementation.

- Advanced Spark: Catalyst, Tungsten, physical plans and shuffle internals.
- Advanced PySpark/SQL: window functions, joins, complex aggregations/types, UDFs and query optimization.
- Streaming: Structured Streaming, watermarks and stateful operations.
- Delta internals: transaction log, checkpoints and concurrency.
- Optimization: AQE, skew, salting, Z-ordering, liquid clustering and data skipping.
- Databricks: Lakeflow Declarative Pipelines, serverless compute and SQL warehouses.
- AWS: IAM, KMS, networking, Glue, SQS, SNS and CloudWatch.
- Python: OOP, decorators, generators, exception handling and testing.
- System design: capacity, throughput, SLAs and failure domains.
- SQL interviews: advanced windows, plans and optimization.

Do not mark these topics mastered merely because the project uses related features.

## 22. Definition of done

BillFlow is interview-ready when the learner can independently:
1. Explain the end-to-end architecture.
2. Add a feed through metadata/configuration.
3. Explain discovery, validation, quarantine and Auto Loader ingestion.
4. Explain Bronze/Silver/Gold responsibilities and lineage.
5. Implement WINS group readiness, EOD recovery and full-date correction.
6. Explain why historical reprocessing does not delete checkpoints.
7. Implement independent IMOS processing and safe recovery.
8. Apply CDC inserts, updates and deletes with ordering, watermarks and replay.
9. Recover safely from processing failures.
10. Prove which deliveries created a Silver result.
11. Tune Spark jobs and explain physical plans.
12. Explain Delta transaction and concurrency behaviour.
13. Defend orchestration, monitoring, security and design trade-offs.

## 23. First required action

Do not immediately generate application code.

1. Inspect the current repository.
2. Compare existing implementation with this specification.
3. Produce an implementation gap analysis.
4. Map current files/components to target responsibilities.
5. Identify reusable components and architectural conflicts.
6. Recommend the first implementation phase.
7. Present design and acceptance criteria for approval.

The first proposed phase is the common control-plane data model: `feed_registry`, `feed_schema_contracts`, `delivery_manifest`, `file_validation_results`, `ingestion_events`, `processing_runs`, `processing_run_inputs`, `reprocessing_requests` and `cdc_watermarks`.

Do not modify application code until the gap analysis and first-phase design are reviewed.

**Authority:** This file is the authoritative BillFlow architecture and implementation specification. Any future approved architecture change must be reflected here so separate conversations and coding tools do not create conflicting designs.