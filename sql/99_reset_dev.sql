-- Reset the DEV catalog to reprocess from scratch (intentional reprocessing, topic A13).
-- This is the one legitimate reason to delete checkpoints: you ALSO drop the target tables.
-- Never do this in prod. Run in a notebook (the last cell needs dbutils).

DROP TABLE IF EXISTS billflow_dev.bronze.fundhouse_txn;
DROP TABLE IF EXISTS billflow_dev.bronze.orders_txn;
DROP TABLE IF EXISTS billflow_dev.bronze.posfeed;
DROP TABLE IF EXISTS billflow_dev.bronze.legacy_acct_master;
-- registry feeds you ingested later: one bronze table per registry `table`, drop those too
DROP TABLE IF EXISTS billflow_dev.ops.file_events;
-- missing_files was a TABLE before and is a VIEW now. Run whichever matches what you have; the other errors, ignore it.
DROP TABLE IF EXISTS billflow_dev.ops.missing_files;
DROP VIEW IF EXISTS billflow_dev.ops.missing_files;
DROP VIEW IF EXISTS billflow_dev.ops.v_landing_findings;
DROP TABLE IF EXISTS billflow_dev.ops.calendar_checks;
DROP TABLE IF EXISTS billflow_dev.ops.landing_findings;
-- Step 4 originally used ops.file_manifest and ops.file_status_history. If you created them, drop them:
DROP TABLE IF EXISTS billflow_dev.ops.file_manifest;
DROP TABLE IF EXISTS billflow_dev.ops.file_status_history;
DROP VIEW IF EXISTS billflow_dev.ops.v_released_files;
DROP VIEW IF EXISTS billflow_dev.ops.v_files_needing_action;

-- Python cell (not SQL):
-- dbutils.fs.rm("/Volumes/billflow_dev/ops/checkpoints/bronze", True)
-- dbutils.fs.rm("/Volumes/billflow_dev/landing/files", True)
-- dbutils.fs.rm("/Volumes/billflow_dev/landing/s3files", True)
