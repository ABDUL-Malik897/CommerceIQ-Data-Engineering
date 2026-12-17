# Databricks notebook source

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

LANDING = "/Volumes/commerceiq/source/landing"

STATE = "/Volumes/commerceiq/operations/streaming_state"

PIPELINES = ["orders", "logistics", "pricing"]

EVENT_SCHEMA = spark.table(
    "commerceiq.source.historical_events"
).schema

EVENT_COLUMNS = EVENT_SCHEMA.fieldNames()


# ==========================================
# BATCH INGESTION
# ==========================================

batch = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("mode", "FAILFAST")
    .option("enforceSchema", "false")
    .option("pathGlobFilter", "*.csv")
    .schema(EVENT_SCHEMA)
    .load(f"{LANDING}/batch/historical_events")
    .select(
        "*",
        F.col("_metadata.file_path")
        .alias("source_file")
    )
    .withColumn(
        "ingested_at", F.current_timestamp()
    )
    .withColumn(
        "ingestion_date", F.current_date()
    )
    .withColumn(
        "ingestion_method", F.lit("spark_batch")
    )
    .withColumn(
        "_rescued_data", F.lit(None).cast("string")
    )
)

assert batch.filter(
    F.col("event_id").isNull()
    | F.col("pipeline").isNull()
    | (~F.col("pipeline").isin(PIPELINES))
).count() == 0

assert batch.count() == (
    batch.select("event_id").distinct().count()
)

for pipeline in PIPELINES:

    target = f"commerceiq.bronze.{pipeline}_batch"

    incoming = batch.filter(
        F.col("pipeline") == pipeline
    )

    existing = spark.table(target)

    # Reject modified or missing historical records.
    # Previously ingested events are immutable.

    assert (
        existing.select(*EVENT_COLUMNS)
        .exceptAll(
            incoming.select(*EVENT_COLUMNS)
        )
        .limit(1).count() == 0
    ), f"Historical source changed: {pipeline}"

    before = existing.count()

    incoming.select(
        *existing.columns
    ).createOrReplaceTempView("batch_stage")

    spark.sql(f"""
        MERGE INTO {target} AS t
        USING batch_stage AS s
        ON t.event_id = s.event_id

        WHEN NOT MATCHED THEN INSERT *
    """)

    after = spark.table(target).count()

    assert after == incoming.count()

    print(
        f"BATCH {pipeline}: "
        f"{after - before} new events, "
        f"{after} total events"
    )


# ==========================================
# STREAMING INGESTION
# ==========================================

def run_stream(pipeline):

    target = f"commerceiq.bronze.{pipeline}_stream"

    before = spark.table(target).count()

    streaming_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option(
            "cloudFiles.schemaLocation",
            f"{STATE}/schemas/{pipeline}"
        )
        .option(
            "cloudFiles.schemaEvolutionMode",
            "none"
        )
        .option(
            "cloudFiles.includeExistingFiles",
            "true"
        )
        .option(
            "cloudFiles.allowOverwrites",
            "false"
        )
        .option(
            "rescuedDataColumn",
            "_rescued_data"
        )
        .schema(EVENT_SCHEMA)
        .load(f"{LANDING}/stream/{pipeline}")
        .select(
            "*",
            F.col("_metadata.file_path")
            .alias("source_file")
        )
        .withColumn(
            "ingested_at", F.current_timestamp()
        )
        .withColumn(
            "ingestion_date", F.current_date()
        )
        .withColumn(
            "ingestion_method",
            F.lit("auto_loader")
        )
    )

    query = (
        streaming_df.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            f"{STATE}/checkpoints/{pipeline}"
        )
        .trigger(availableNow=True)
        .toTable(target)
    )

    query.awaitTermination()

    after = spark.table(target).count()

    print(
        f"STREAM {pipeline}: "
        f"{after - before} new events, "
        f"{after} total events"
    )


for pipeline in PIPELINES:

    run_stream(pipeline)

print("\nTASK 1: INGESTION COMPLETED")
