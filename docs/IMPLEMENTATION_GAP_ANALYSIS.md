# BillFlow — Implementation Gap Analysis

**Baseline:** `docs/BILLFLOW_MASTER_ARCHITECTURE.md` v1.0  
**Review branch:** `architecture/master-source-of-truth-v1`  
**Review type:** Static repository inspection; no code changes or runtime tests performed in this review.

## 1. Executive assessment

The repository contains a substantial and useful **common ingestion and file-control prototype** (approximately the original Steps 1–4). It is not yet the agreed end-to-end WINS/IMOS/Legacy processing platform.

Existing strengths include a metadata-driven feed registry, family expansion and contract validation, multiple-format inspection, Auto Loader ingestion with per-feed checkpoints, append-only file-control events, a released-file gate, missing-file calendar checks, large-feed Spark inspection, registry-driven fleet orchestration and automated test definitions.

The principal missing capability is the business-processing layer: WINS group readiness and date-scoped rebuild, independent IMOS processing, Legacy CDC application to Silver, Gold outputs, reprocessing orchestration, and operational email alerting.

**Recommendation:** preserve the working ingestion/control foundation where it matches the approved architecture, but reconcile the two material contract conflicts in section 5 before changing application code.

## 2. Review scope and evidence

Reviewed the repository tree and relevant contents on this branch, including:

- `README.md`, `databricks.yml`, `pyproject.toml`, `.github/workflows/ci.yml`.
- `docs/ARCHITECTURE.md`, `docs/END_TO_END_FILE_LIFECYCLE.md`, `docs/STEP4_FILE_CONTROL.md`, `docs/STEP4B_FEED_REGISTRY.md`, `docs/STEP4C_LARGE_FILES_AND_FLEET.md`.
- `docs/DESIGN_PIPELINE_PATTERNS.md`, `docs/DESIGN_FAULTS_AND_REPROCESSING.md`.
- `src/billflow/registry.py`, `contracts.py`, `feeds/registry.yml`, `sources.py`, `bronze/ingest.py`.
- `src/billflow/control/manifest.py`, `landing.py`, `checks.py`, `run_control.py`, `plan.py`, `release.py`, `inspect_local.py`, `inspect_spark.py`.
- `resources/bronze_job.yml`, `fleet_job.yml`, `verify_job.yml`, `sql/00_setup_catalog.sql`, and representative tests.

This was a GitHub source inspection only. `pytest`, Ruff, Databricks bundle validation, Spark integration tests and an actual Databricks run were **not executed**. CI workflow configuration exists, but no claim is made here that the current branch has a passing run.

## 3. Current implementation inventory

Status meanings: **Implemented** means the repository contains a corresponding implementation; it does not mean production deployment has been independently proven. **Partial** means a useful foundation exists but it does not satisfy the full v1.0 contract. **Not implemented** means the reviewed tree contains no corresponding business implementation.

| Capability | Status | Evidence / observations |
|---|---|---|
| Synthetic multi-format feed generation | Implemented | `generator/generate.py`; CSV, JSON, delimited text and Parquet test data are represented. |
| Metadata-driven feed registry | Implemented | `feeds/registry.yml`, `registry.py`, `contracts.py`; supports feed families, inheritance/overrides, schema/format/size/cadence configuration and validation. |
| Source adapter derived from registry | Implemented | `sources.py` maps source formats to Auto Loader reader formats and per-feed paths/tables. |
| Auto Loader Bronze ingestion | Implemented | `bronze/ingest.py`; `availableNow`, per-feed checkpoint and schema locations, source file metadata, append-oriented Bronze writes. |
| Independent ingestion checkpoints | Implemented | Checkpoint and schema paths are derived per source in `bronze/ingest.py`. |
| Local and Spark file inspectors | Implemented | `inspect_local.py` and `inspect_spark.py`; the Spark inspector streams SHA-256 in chunks and distributes row-level measurements. |
| File contract evaluation | Partial | `checks.py` supports format/completeness, date, identity, schema/type, claim and sequence checks. Some current rules conflict with the approved source contract; see section 5. |
| File event history and current-state views | Implemented | `ops.file_events`, `ops.file_state`, `ops.v_released_files`, `ops.v_files_needing_action` in `manifest.py`. |
| Missing-file calendar checks | Implemented | `calendar_checks` and `missing_files` view. This is feed/cadence-oriented, not the WINS group SLA/readiness gate. |
| Duplicate/content identity and overwrite detection | Implemented | SHA-256, duplicate/repeated-content rules, `OVERWRITE_HELD`, reconciliation of duplicate ownership. |
| Manual release/supersede | Implemented | `release.py` appends auditable operator-decision events with actor and reason. |
| Dynamic small/large feed fan-out | Implemented | `plan.py` and `fleet_job.yml`; concurrency 10 for small and 3 for large feeds. |
| Weekly full verification job definition | Partial | `verify_job.yml` exists; schedule is paused and deployment/runtime has not been verified. |
| Corrected-delivery linking and automated supersession | Partial | New paths/content versions are detected and operator supersede exists. Automatic supersedes-by-business-scope and downstream reprocessing are not implemented. |
| Reprocessing request and input lineage | Not implemented | No `processing_runs`, `processing_run_inputs` or `reprocessing_requests` business tables/workflows found. |
| Trusted-Bronze promotion boundary | Conflict | Auto Loader currently ingests every newly discovered file to Bronze before file control evaluates it. The approved v1.0 rule says invalid deliveries must not enter trusted Bronze. |
| WINS group readiness / 2 PM / EOD | Not implemented | No dataset/group membership model, group readiness evaluator, scheduled catch-up/EOD state machine or escalation email implementation found. |
| IMOS independent business processing | Not implemented | No IMOS source-specific Silver handlers or independent processing-run implementation found. |
| Legacy CDC Silver apply | Partial foundation only | Registry has legacy Parquet family examples and `op`/`sys_change_version` fields; current `CT_SEQUENCE` logic validates delivery windows. No target-table CDC MERGE/delete/watermark processor found. |
| Silver transformation tables | Not implemented | Existing lifecycle documentation explicitly marks Silver Step 5 as not built. No Silver package/processing handlers found in the reviewed tree. |
| Gold billing and reconciliation | Not implemented | README lists these as future build steps; no Gold business-processing implementation found. |
| `.trn` output and delivery | Not implemented | Present in target docs/roadmap, not yet an implemented output workflow in the reviewed source tree. |
| Email escalation | Not implemented | `run_control.py` prints action-needed messages; no email/notification adapter or delivery SLA alert workflow found. |
| Operational metrics/monitoring | Partial | Append-only event and calendar tables provide an audit foundation; no complete SLA metrics, CDC lag dashboard or email escalation implementation found. |
| AWS S3 external storage integration | Partial | Registry distinguishes managed/external volumes and uses a file-events option; setup SQL creates managed development volumes and documents external volumes as a future setup. |
| Unity Catalog governance/security | Partial | Catalog/schemas/volumes are provisioned by SQL; grants, privilege model and production service-principal configuration are not completed. |
| CI checks | Implemented configuration | `.github/workflows/ci.yml` defines Ruff and pytest with local Spark dependencies. Runtime success was not verified in this review. |
| Databricks deployment automation | Partial | `databricks.yml` and job YAML exist; production service principal is commented as future work and no deployment workflow was found in the reviewed CI file. |

## 4. Existing design worth preserving

1. **Registry-driven architecture:** keep the principle that one reviewed feed configuration drives ingestion, file inspection and tests. The family expansion mechanism is a strong starting point for 50+ feeds.
2. **Per-feed Auto Loader state:** keep independent checkpoints and schema locations. Do not share a checkpoint across independent ingestion streams.
3. **Separation of measurement and verdict logic:** `inspect_local.py` / `inspect_spark.py` produce facts and `checks.py` applies contract decisions. This is a good testing and scale boundary.
4. **Append-only file event history:** `file_events` with current-state views is a useful audit pattern. Extend or project it rather than discarding its history semantics.
5. **Dynamic fleet orchestration:** `plan.py` and `fleet_job.yml` already demonstrate registry-driven fan-out and separate concurrency for small/large feeds.
6. **Large-file inspection:** chunked driver-side hashing and distributed Spark measurements are useful; the existing docs correctly disclose parser and real-scale testing limitations.

## 5. Architecture conflicts to resolve before application code

### 5.1 Validation currently happens after Bronze ingestion

Current flow in `END_TO_END_FILE_LIFECYCLE.md` and `STEP4_FILE_CONTROL.md` is:

`landing -> Auto Loader Bronze (all discovered files) -> file control -> released-file gate -> Silver`

That makes Bronze a raw, untrusted evidence layer and prevents unreleased records from reaching Silver through `v_released_files`. However, the approved v1.0 specification says invalid deliveries must not be promoted into **trusted Bronze**.

**Approved target resolution:** use three distinct storage stages and preserve every delivery.

1. **Incoming landing:** receive the upstream object and establish that the upload is complete using an agreed completion protocol.
2. **Immutable raw archive:** assign a unique delivery ID and copy every completed delivery byte-for-byte to a unique raw-archive key before validation. This includes valid, invalid, empty, corrupt, duplicate, late and corrected deliveries. Verify size/checksum and record the source object version and raw archive URI. Never overwrite or delete this preserved object as part of normal processing.
3. **Accepted archive:** after validation succeeds, publish a separate immutable accepted copy/object under a different prefix. Auto Loader watches only this accepted prefix. Rejected deliveries remain preserved in raw archive, with quarantine status and validation evidence; they are never promoted to accepted archive or trusted Bronze.

The quarantine area may store a validation report and a pointer to the raw archive rather than duplicating the file. If raw archival fails, validation and promotion are blocked, the source is retained, and archival is retried/escalated. Do not acknowledge successful receipt to upstream until durable preservation is confirmed.

Do not silently call the existing Bronze table trusted while it contains rejected source rows. The raw archive is the audit/replay record of what upstream sent; the accepted archive is the ingestion eligibility zone.

### 5.2 Existing Legacy CT_SEQUENCE logic is not the agreed CDC apply contract

Current `contracts.py` / `checks.py` define `CT_SEQUENCE` as a file-delivery window with `from_version` and `to_version` marker claims. The inspector checks that file row versions sit in that window and that delivery windows chain. The existing check path also compares sender-claimed record counts and monetary amounts.

The approved design is different: Legacy SQL performs change capture upstream and sends CDC Parquet events; Databricks applies those events using a monotonically increasing sequence per source table. This is not a request for Databricks to run SQL Server Change Tracking or calculate upstream control totals.

**Recommended resolution:** retain the per-row source sequence and operation as the CDC application contract; implement a per-table committed watermark, deterministic per-key event ordering, duplicate/replay protection and gap recovery. Do not make a `_SUCCESS` CT window marker or Databricks-side CT calculation a prerequisite unless the upstream team explicitly confirms it is part of the Parquet delivery contract. The Legacy CDC processor is missing.

### 5.3 Control-total checks must not be inherited by default

`checks.py` currently compares sender-claimed record count and amount against measured values. The agreed requirements say Databricks does not own upstream CT/business control-total reconciliation; Legacy SQL handles its own controls.

**Recommended resolution:** do not carry monetary control-total reconciliation or upstream CT checks into the common Databricks control plane. Preserve only technical file-integrity/structural checks that are explicitly part of a feed's transport contract (for example, a required header/footer marker to detect truncation). Record structural validation separately from financial/business control totals. Confirm per-feed contracts before enabling any record-count claim comparison.

### 5.4 Registry configuration and runtime control tables must not become competing sources of truth

Today `feeds/registry.yml` is explicitly the authoring source of truth. The master architecture also calls for runtime `feed_registry` and `feed_schema_contracts` control data.

**Recommended resolution:** keep version-controlled YAML as the canonical, reviewed configuration source. At deploy/startup, materialize a versioned immutable registry/contract snapshot into Delta (or publish equivalent runtime views) for operational lookup and run lineage. Never maintain the same feed contract manually in YAML and in a separately editable Delta table. Store the config version/hash with each delivery and processing run.

### 5.5 Delivery identity needs a deliberate upgrade

Current control logic defines delivery ID as source plus relative path, content ID as SHA-256, and a version as `(delivery_id, sha256)`. This works for path-based detection and same-path overwrite handling, but it does not make every corrected arrival a new standalone delivery ID.

**Recommended resolution:** use a generated immutable `delivery_id` per received delivery event; retain `source_path`, `sha256` and an explicit `delivery_version`/supersedes relationship as attributes. Preserve a separate content identity for duplicate detection. A corrected delivery must have a new ID even when its source filename resembles the prior one.

### 5.6 Empty-file policy is not explicit in the current verdict function

The approved contract says a zero-byte, zero-row or header-only file fails for every feed. The current `evaluate()` flow in `checks.py` tests parsing, malformed rows, evidence, dates, identity, schema, claims, sequence and anomaly, but no unconditional `rows == 0` rejection is visible in the reviewed function.

**Recommended resolution:** add an explicit feed-independent empty-delivery verdict before other release decisions. Tests must cover zero-byte, header-only and zero-row Parquet/JSON/text inputs. A real no-change day must be represented by an explicit upstream delivery contract or an auditable approved exception—not silently accepted as an empty file.

### 5.7 Dataset processing metadata does not exist yet

Current `file_state` / `v_released_files` describes file versions. It cannot represent WINS group readiness, the exact selected deliveries for a business-date run, IMOS feed-level processing, Legacy apply progress or historical reprocessing.

**Recommended resolution:** add separate processing entities: group/feed processing runs, relational run-input rows, reprocessing requests, output/publication metadata and per-table CDC watermarks. Do not overload the file event table with business-run state.

### 5.8 Synthetic feed mapping is not yet explicit

The current registry uses neutral feeds such as `fundhouse`, `orders`, `posfeed_1`…`posfeed_5`, `opsmonthly` and `legacy_*`. Existing design docs describe these as analogues, not as a final explicit mapping to the confirmed WINS/IMOS/Legacy contracts.

**Recommended resolution:** define a documented synthetic mapping. The existing `posfeed_*` family is a candidate WINS analogue, but confirm exact membership and mandatory status. Do not assume `orders` or `fundhouse` is an IMOS feed without an agreed mapping. Each Legacy table example must include the CDC operation and per-table sequence contract.

## 6. Target capability map

| Target capability | Current baseline | Main work required |
|---|---|---|
| Common metadata/configuration | YAML registry exists | Add group/processing metadata, canonical snapshot/versioning and stable feed IDs. |
| Delivery control | Event-sourced file events exist | Refine generated delivery identity, correction link, explicit empty rejection, validation result detail and accepted/rejected promotion boundary. |
| Trusted Bronze | Auto Loader exists | Restrict ingestion to accepted deliveries; retain per-feed checkpoints and source lineage. |
| WINS | Not implemented | Mandatory group registry, 2 PM evaluator, escalation, EOD catch-up, date-scoped input selection, full group rebuild and safe `replaceWhere`. |
| IMOS | Not implemented | Independent feed processing handlers, run lineage and feed-specific idempotent Silver writes. |
| Legacy | Parquet ingestion foundation exists | CDC operation contract, sequence ordering, Delta MERGE/delete, per-table committed watermark, gap/replay logic. |
| Silver/Gold | Not implemented | Trusted Silver tables, date-scoped business outputs, Gold billing/reconciliation. |
| Operations | Audit foundation exists | Email notification adapter, SLA state machine, metrics, dashboards/runbooks and failure recovery. |
| Production deployment | Partial | Real S3 external location, IAM/Unity Catalog grants, production service principal, deployment promotion and operational validation. |

## 7. Recommended implementation sequence

### Phase 0 — Freeze the reconciled design contracts

Document and approve the validation/promotion boundary, what constitutes technical structural validation versus business control totals, canonical YAML-to-Delta snapshot behaviour, synthetic feed mapping and exact Legacy CDC event fields/gap semantics. This phase should resolve the conflicts in section 5, not write business code.

### Phase 1 — Control-plane model

Design concrete schemas, keys, state transitions and test cases for the registry snapshot, delivery manifest/event history, validation results, ingestion events, processing runs, processing-run inputs, reprocessing requests and CDC watermarks. Reuse the existing `file_events` model where appropriate; avoid duplicate state stores.

### Phase 2 — Corrected delivery validation and trusted Bronze boundary

Implement immutable delivery IDs, validation-first accepted/rejected handling, explicit empty-file failure, correction/supersession linking and safe Auto Loader ingestion of accepted deliveries. Add recovery tests and preserve the current per-feed checkpoint principle.

### Phase 3 — WINS business processing

Implement mandatory feed group configuration, 2 PM readiness, escalation mail, catch-up checks until EOD, business-date input snapshot, full-date rebuild, validation and scoped atomic Delta replacement.

### Phase 4 — IMOS independent processing

Implement per-feed processing runs, input lineage, independent failure/retry and feed-specific Silver publication.

### Phase 5 — Legacy CDC replication

Implement CDC validation, per-key ordering, deduplication, sequence-gap handling, Delta MERGE/delete, watermark commit and replay recovery.

### Phase 6 — Gold and downstream billing

Implement Gold date-based consumption, billing calculations, reconciliation and `.trn` generation/delivery according to synthetic business contracts.

### Phase 7 — Production readiness

Complete alerting/metrics, Unity Catalog grants, AWS storage integration, service principals, CI/CD deployment, performance benchmarks and operational runbooks.

## 8. Acceptance criteria for the first code phase

Do not begin Phase 1 implementation until Phase 0 decisions are recorded. Phase 1 is accepted when:

1. Each registered feed has a stable ID and versioned configuration snapshot.
2. A delivery ID identifies one received delivery, independently of filename and content hash.
3. File state, validation results and business processing state are represented separately.
4. State transitions are constrained and auditable.
5. Processing-run inputs identify exact delivery IDs/versions.
6. WINS, IMOS and Legacy can express their distinct processing mode without custom logic embedded in the common manifest.
7. The existing `file_events` event history can be reused or migrated without losing audit history.
8. Unit tests cover state transitions, identity, duplicate/correction linking and run-input lineage.

## 9. Review conclusion

The current repository is a good foundation for the ingestion/control portion of BillFlow, but it is not yet the full interview-ready platform described in the master specification. The first implementation work should not be Silver transformations immediately: first reconcile the ingestion trust boundary and Legacy validation semantics, then design the control-plane model. This will prevent building the WINS/IMOS/CDC workflows on top of conflicting delivery assumptions.

**Verification note:** This document records static findings from the reviewed GitHub files. Run CI and Databricks integration tests after the branch is checked out and dependencies/workspace are available.