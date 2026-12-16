-- BillFlow Unity Catalog setup. Topics: D1, D2.
-- Run in a SQL editor or notebook. Replace billflow_dev with billflow_prod for prod.
-- On Free Edition, CREATE CATALOG uses default storage. If it is refused, use your
-- workspace catalog instead and pass it as --catalog / var.catalog.

CREATE CATALOG IF NOT EXISTS billflow_dev COMMENT 'BillFlow synthetic billing lakehouse (dev)';
USE CATALOG billflow_dev;

CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw upstream files (volumes only, no tables)';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Append-only raw rows + file metadata';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Typed, deduplicated, conformed data';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Billing runs, billing lines, .trn outbox';
CREATE SCHEMA IF NOT EXISTS ops     COMMENT 'Manifests, run log, reconciliation, delivery log, checkpoints';

-- Managed volumes for Free Edition. With your own AWS account, landing becomes an
-- EXTERNAL volume over an external location on s3://<your-bucket>/landing (step 18).
CREATE VOLUME IF NOT EXISTS landing.files     COMMENT 'Upstream feeds land here';
CREATE VOLUME IF NOT EXISTS ops.checkpoints   COMMENT 'Auto Loader checkpoints and schema locations';
CREATE VOLUME IF NOT EXISTS gold.outbox       COMMENT '.trn files waiting for delivery';

-- Second landing volume for feeds that arrive via S3 (legacy extracts, orders, ops files).
-- Dev: a managed volume stands in for it so everything runs on Free Edition.
-- Real setup (step 18): CREATE EXTERNAL VOLUME landing.s3files LOCATION 's3://<your-bucket>/landing'
-- over an external location; the registry entry says volume_kind: external, nothing else changes.
CREATE VOLUME IF NOT EXISTS landing.s3files   COMMENT 'Feeds delivered through S3 (external volume in real setup)';
