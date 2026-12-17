# Databricks notebook source
from pyspark.sql import functions as F
import json

CATALOG = "commerceiq"

spark.sql(f"USE CATALOG {CATALOG}")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Discover the existing streaming seed table.
seed_tables = []

for schema in spark.sql("SHOW SCHEMAS IN commerceiq").collect():
    schema_name = schema[0]

    if schema_name == "information_schema":
        continue

    for table in spark.sql(
        f"SHOW TABLES IN commerceiq.{schema_name}"
    ).collect():
        if table.tableName == "live_seed_events":
            seed_tables.append(
                f"commerceiq.{schema_name}.{table.tableName}"
            )

assert len(seed_tables) == 1, (
    f"Expected one streaming seed table, found {seed_tables}"
)

seed = spark.table(seed_tables[0])

EVENT_COLUMNS = seed.columns

# Discover the existing streaming input volume.
volumes = []

for schema in spark.sql("SHOW SCHEMAS IN commerceiq").collect():
    schema_name = schema[0]

    if schema_name == "information_schema":
        continue

    for volume in spark.sql(
        f"SHOW VOLUMES IN commerceiq.{schema_name}"
    ).collect():
        volumes.append(
            f"/Volumes/commerceiq/{schema_name}/{volume[1]}"
        )

print("Available volumes:", volumes)

spark.sql("""
CREATE SCHEMA IF NOT EXISTS commerceiq.operations
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS commerceiq.operations.test_wave_registry (
    wave_id INT,
    replay_at TIMESTAMP
)
USING DELTA
""")

spark.sql("""
MERGE INTO commerceiq.operations.test_wave_registry AS target
USING (
    SELECT 3 AS wave_id, current_timestamp() AS replay_at
) AS source
ON target.wave_id = source.wave_id
WHEN NOT MATCHED THEN INSERT *
""")

replay_at = spark.sql("""
SELECT replay_at
FROM commerceiq.operations.test_wave_registry
WHERE wave_id = 3
""").first()["replay_at"]

wave3 = (
    seed
    .withColumn(
        "_old_number",
        F.regexp_extract("cart_id", r"(\d+)$", 1).cast("int")
    )
    .filter(F.col("_old_number").between(1, 10))
    .withColumn("_new_number", F.col("_old_number") + 100)
    .withColumn(
        "cart_id",
        F.concat(
            F.lit("L-CART-"),
            F.lpad(F.col("_new_number").cast("string"), 5, "0")
        )
    )
    .withColumn(
        "event_id",
        F.concat(
            F.col("cart_id"),
            F.lit("-E"),
            F.lpad(F.col("event_seq").cast("string"), 2, "0")
        )
    )
    .withColumn(
        "order_id",
        F.when(
            F.col("order_id").isNotNull(),
            F.concat(
                F.lit("L-ORD-"),
                F.lpad(
                    F.col("_new_number").cast("string"),
                    5,
                    "0"
                )
            )
        ).otherwise(F.lit(None).cast("string"))
    )
    .withColumn("_replay_at", F.lit(replay_at))
    .withColumn(
        "event_time",
        F.expr("""
            timestampadd(
                SECOND,
                CAST(event_seq * 5 - 60 AS INT),
                _replay_at
            )
        """)
    )
    .select(*EVENT_COLUMNS)
)

assert wave3.select("cart_id").distinct().count() == 10

assert (
    wave3.count()
    == wave3.select("event_id").distinct().count()
)

display(
    wave3.groupBy("pipeline")
    .agg(
        F.count("*").alias("events"),
        F.countDistinct("cart_id").alias("unique_carts")
    )
)

print("PASS: Third streaming wave generated")
print("New unique carts: 10")
print("Expected total CommerceIQ carts: 2110")

# COMMAND ----------

from pyspark.sql import functions as F

pipeline_paths = {
    "orders": "/Volumes/commerceiq/source/landing/stream/orders",
    "logistics": "/Volumes/commerceiq/source/landing/stream/logistics",
    "pricing": "/Volumes/commerceiq/source/landing/stream/pricing"
}

for pipeline, directory in pipeline_paths.items():

    reference = (
        spark.read.schema(seed.schema)
        .json(f"{directory}/wave_01.json")
    )

    labels = [
        row["pipeline"]
        for row in reference.select("pipeline").distinct().collect()
        if row["pipeline"] is not None
    ]

    assert labels, f"No pipeline label found: {pipeline}"

    pipeline_df = (
        wave3
        .filter(F.col("pipeline").isin(labels))
        .withColumn(
            "event_time",
            F.date_trunc("MILLISECOND", F.col("event_time"))
        )
    )

    cart_count = pipeline_df.select("cart_id").distinct().count()
    event_count = pipeline_df.count()

    assert cart_count == 10, (
        f"{pipeline}: Expected 10 carts, found {cart_count}"
    )

    records = (
        pipeline_df
        .orderBy("event_id")
        .select(
            F.to_json(
                F.struct(*EVENT_COLUMNS),
                options={
                    "ignoreNullFields": "false",
                    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
                }
            ).alias("json")
        )
        .collect()
    )

    payload = "\n".join(
        row["json"] for row in records
    ) + "\n"

    path = f"{directory}/wave_03.json"

    existing_files = [
        file.name
        for file in dbutils.fs.ls(directory)
    ]

    if "wave_03.json" not in existing_files:

        dbutils.fs.put(path, payload, False)

        print(f"PASS: {pipeline} wave 03 published")

    else:

        print(f"NOTICE: {pipeline} wave 03 already exists")

    saved = spark.read.schema(pipeline_df.schema).json(path)

    assert saved.count() == event_count
    assert saved.exceptAll(pipeline_df).count() == 0
    assert pipeline_df.exceptAll(saved).count() == 0

    print(f"PASS: {pipeline} file verified")
    print(f"Unique carts: {cart_count}")
    print(f"Total events: {event_count}")
    print("-" * 55)

print("=" * 55)
print("THIRD STREAMING WAVE SUCCESSFULLY PUBLISHED")
print("Expected historical carts: 2000")
print("Expected streaming carts: 110")
print("Expected combined carts: 2110")
print("=" * 55)

# COMMAND ----------

def inspect_directories(path, depth=0):

    if depth > 4:
        return

    try:
        for item in dbutils.fs.ls(path):

            print("  " * depth + item.path)

            if item.isDir():
                if "checkpoint" not in item.path.lower():
                    inspect_directories(
                        item.path,
                        depth + 1
                    )

    except Exception as e:
        print(f"Unable to inspect: {path}")


print("=" * 60)
print("COMMERCEIQ STORAGE DIRECTORY INSPECTION")
print("=" * 60)

for volume_path in volumes:

    print("\nVOLUME:", volume_path)
    inspect_directories(volume_path)

print("=" * 60)
print("INSPECTION COMPLETED")
print("=" * 60)

display(
    wave3.groupBy("pipeline").count()
)

# COMMAND ----------

