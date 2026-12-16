-- Reset the DEV catalog to reprocess from scratch (intentional reprocessing, topic A13).
-- This is the one legitimate reason to delete checkpoints: you ALSO drop the target tables.
-- Never do this in prod. Run in a notebook (the last cell needs dbutils).

DROP TABLE IF EXISTS billflow_dev.bronze.fundhouse_txn;
DROP TABLE IF EXISTS billflow_dev.bronze.orders_txn;
DROP TABLE IF EXISTS billflow_dev.bronze.positions_txn;
DROP TABLE IF EXISTS billflow_dev.bronze.legacy_txn;
DROP TABLE IF EXISTS billflow_dev.ops.file_manifest;
DROP TABLE IF EXISTS billflow_dev.ops.file_status_history;
DROP TABLE IF EXISTS billflow_dev.ops.missing_files;

-- Python cell (not SQL):
-- dbutils.fs.rm("/Volumes/billflow_dev/ops/checkpoints/bronze", True)
-- dbutils.fs.rm("/Volumes/billflow_dev/landing/files", True)
