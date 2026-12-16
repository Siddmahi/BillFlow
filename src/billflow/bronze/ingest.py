"""Bronze ingestion with Auto Loader. Topics: A1, A2, A4, A5, A6 (part), A11.

Bronze rules:
  * append-only, lossless, replayable: every row keeps its source file and ingest time
  * no business logic and no type casting for text formats: csv/json/txt land as STRING
    (types are applied in silver, where bad values can be quarantined instead of lost)
  * one stream = one checkpoint = one target table; checkpoints are never shared or deleted

Run as a job task (see resources/bronze_job.yml):
    python ingest.py --catalog billflow_dev --source fundhouse
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path


# Databricks runs python-file tasks with exec(), so __file__ is NOT defined there.
# The job passes --src-path (the bundle's synced src folder) and we add it to sys.path
# before importing our package. Locally, __file__ exists and the fallback is used.
# The standard long-term fix is packaging a wheel (see build order step 11).
def _bootstrap_path(argv: list[str]) -> None:
    if "--src-path" in argv:
        sys.path.insert(0, argv[argv.index("--src-path") + 1])
    elif "__file__" in globals():
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


_bootstrap_path(sys.argv)

from billflow.sources import Source, get_source


def paths(catalog: str, source: Source) -> dict:
    return {
        "landing": f"/Volumes/{catalog}/landing/{source.volume}/{source.path}/",
        # Checkpoint and schema location live in a volume, one folder per stream.
        "checkpoint": f"/Volumes/{catalog}/ops/checkpoints/bronze/{source.name}/",
        "schema": f"/Volumes/{catalog}/ops/checkpoints/bronze/{source.name}/_schema/",
        "table": f"{catalog}.bronze.{source.table}",
    }


def read_stream(spark, source: Source, p: dict):
    from pyspark.sql import functions as F

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", source.fmt)
        # Only data files. Control files (.ctl) and _SUCCESS markers are handled by file control.
        .option("pathGlobFilter", source.glob)
        # Directory listing is fine at hundreds of files per feed. External (S3) feeds with
        # discovery: file_events use managed file events instead (A3), which needs an external
        # location with file events enabled. Listing and events find the SAME files; events are
        # just cheaper at scale and lower latency.
        .option("cloudFiles.useManagedFileEvents" if source.use_file_events else "cloudFiles.useNotifications",
                "true" if source.use_file_events else "false")
    )
    if source.schema_checked:
        reader = (
            reader
            # Auto Loader stores the inferred schema here and tracks its evolution (A4).
            .option("cloudFiles.schemaLocation", p["schema"])
            # Billing: a new column needs business approval. The stream FAILS on a column it has not
            # seen instead of silently adding it. To approve: update the registry entry, then reset
            # the schema for that feed. Retrying cannot fix this error (A4, A10).
            .option("cloudFiles.schemaEvolutionMode", "failOnNewColumns")
            # Values that do not fit the schema go to _rescued_data instead of being dropped (A5).
            .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        )
    for k, v in source.options.items():
        reader = reader.option(k, v)

    df = reader.load(p["landing"])
    return df.select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modified_ts"),
        F.col("_metadata.file_size").alias("_file_size"),
        F.current_timestamp().alias("_ingest_ts"),
        F.lit(source.name).alias("_source"),
    )


def ingest(spark, catalog: str, source_name: str):
    source = get_source(source_name)
    p = paths(catalog, source)
    q = (
        read_stream(spark, source, p)
        .writeStream.option("checkpointLocation", p["checkpoint"])
        .trigger(availableNow=True)              # process everything new, then stop: batch cost, streaming guarantees
        .toTable(p["table"])
    )
    q.awaitTermination()
    progress = q.lastProgress or {}
    print(f"[{source.name}] -> {p['table']}: {progress.get('numInputRows', 0)} rows in last batch")
    return q


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--source", required=True)
    ap.add_argument("--src-path", help="folder containing the billflow package (set by the job)")
    a = ap.parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    ingest(spark, a.catalog, a.source)


if __name__ == "__main__":
    main()
