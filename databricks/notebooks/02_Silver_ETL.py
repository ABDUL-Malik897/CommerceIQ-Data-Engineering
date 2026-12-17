# Databricks notebook source

from functools import reduce

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("SET TIME ZONE 'UTC'")

PIPELINES = ["orders", "logistics", "pricing"]

EVENT_COLUMNS = spark.table(
    "commerceiq.source.historical_events"
).schema.fieldNames()

METADATA = [
    "source_file",
    "ingested_at",
    "ingestion_date",
    "ingestion_method",
    "_rescued_data"
]


# ==========================================
# EXTRACT
# ==========================================

frames = []

for pipeline in PIPELINES:

    for mode in ["batch", "stream"]:

        df = spark.table(
            f"commerceiq.bronze.{pipeline}_{mode}"
        )

        if "_rescued_data" not in df.columns:

            df = df.withColumn(
                "_rescued_data",
                F.lit(None).cast("string")
            )

        frames.append(
            df.select(
                *EVENT_COLUMNS,
                *METADATA
            )
            .withColumn(
                "_expected_pipeline", F.lit(pipeline)
            )
            .withColumn(
                "_expected_mode", F.lit(mode)
            )
        )

bronze = reduce(
    lambda a, b: a.unionByName(b),
    frames
)


# ==========================================
# REFERENTIAL INTEGRITY
# ==========================================

for key, table in [
    ("customer_id", "customers"),
    ("product_id", "products"),
    ("warehouse_id", "warehouses")
]:

    lookup = (
        spark.table(f"commerceiq.source.{table}")
        .select(key)
        .distinct()
        .withColumn(
            f"_{key}_exists", F.lit(True)
        )
    )

    bronze = bronze.join(
        lookup, key, "left"
    )


# ==========================================
# DATA QUALITY RULES
# ==========================================

rules = []


def require(condition, reason):

    rules.append(
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
    )


def nonblank(name):

    return (
        F.col(name).isNotNull()
        & (F.length(F.trim(F.col(name))) > 0)
    )


def for_event(event, condition, reason):

    require(
        F.when(
            F.col("event_type") == event,
            condition
        ).otherwise(F.lit(True)),
        reason
    )


for name in [
    "event_id", "cart_id", "customer_id",
    "product_id", "warehouse_id", "pipeline",
    "event_type", "source_mode", "city",
    "channel", "currency", "source_file"
]:

    require(
        nonblank(name),
        f"MISSING_{name.upper()}"
    )

require(
    F.col("event_time").isNotNull()
    & (F.col("event_time") <= F.current_timestamp()),
    "INVALID_EVENT_TIME"
)

require(
    F.col("event_seq") > 0,
    "INVALID_EVENT_SEQUENCE"
)

require(
    F.col("quantity") > 0,
    "INVALID_QUANTITY"
)

require(
    F.col("currency") == "INR",
    "INVALID_CURRENCY"
)

require(
    F.col("pipeline") == F.col("_expected_pipeline"),
    "PIPELINE_MISMATCH"
)

require(
    F.col("source_mode") == F.col("_expected_mode"),
    "SOURCE_MODE_MISMATCH"
)

for key in [
    "customer_id", "product_id", "warehouse_id"
]:

    require(
        F.col(f"_{key}_exists") == True,
        f"UNKNOWN_{key.upper()}"
    )

require(
    F.col("_rescued_data").isNull(),
    "RESCUED_DATA_PRESENT"
)

require(
    F.col("ingested_at").isNotNull()
    & F.col("ingestion_date").isNotNull(),
    "MISSING_INGESTION_METADATA"
)

require(
    (
        (F.col("source_mode") == "batch")
        & (F.col("ingestion_method") == "spark_batch")
    )
    |
    (
        (F.col("source_mode") == "stream")
        & (F.col("ingestion_method") == "auto_loader")
    ),
    "INVALID_INGESTION_METHOD"
)

allowed = {
    "orders": [
        "cart_added",
        "checkout_started",
        "payment_attempted",
        "payment_failed",
        "payment_success",
        "order_confirmed",
        "cart_exit"
    ],
    "logistics": [
        "delivery_quote",
        "shipment_created"
    ],
    "pricing": ["price_updated"]
}

valid_type = F.lit(False)

for pipeline, types in allowed.items():

    valid_type = valid_type | (
        (F.col("pipeline") == pipeline)
        & F.col("event_type").isin(types)
    )

require(valid_type, "INVALID_EVENT_TYPE")


# ORDER RULES

for_event(
    "cart_added",
    F.col("cart_price") > 0,
    "INVALID_CART_PRICE"
)

for_event(
    "checkout_started",
    F.col("checkout_price") > 0,
    "INVALID_CHECKOUT_PRICE"
)

for event in [
    "payment_attempted",
    "payment_success",
    "payment_failed",
    "order_confirmed"
]:

    for_event(
        event,
        F.col("payment_method").isin(
            "UPI",
            "Credit Card",
            "Debit Card",
            "Net Banking"
        ),
        "INVALID_PAYMENT_METHOD"
    )

for_event(
    "order_confirmed",
    nonblank("order_id")
    & (F.col("order_value") > 0),
    "INVALID_ORDER"
)

for event in ["cart_exit", "payment_failed"]:

    for_event(
        event,
        nonblank("reason"),
        "MISSING_RECORDED_REASON"
    )


# LOGISTICS RULES

for_event(
    "delivery_quote",
    (F.col("shipping_cost") >= 0)
    & (F.col("delivery_days") > 0)
    & (F.col("stock_available") >= 0)
    & F.col("delivery_serviceable").isNotNull(),
    "INVALID_LOGISTICS_QUOTE"
)

for_event(
    "shipment_created",
    nonblank("order_id"),
    "INVALID_SHIPMENT"
)


# PRICING RULES

for_event(
    "price_updated",
    (F.col("cart_price") > 0)
    & (F.col("checkout_price") > 0)
    & F.col("price_change_pct").between(-15, 30)
    & F.col("demand_score").between(1, 100)
    & nonblank("pricing_reason"),
    "INVALID_PRICING_DATA"
)

for_event(
    "price_updated",

    F.col("checkout_price") == F.bround(
        F.col("cart_price")
        * (100 + F.col("price_change_pct"))
        / 100,
        0
    ),

    "PRICE_CALCULATION_MISMATCH"
)


validated = (
    bronze.withColumn(
        "dq_reason",
        F.concat_ws("; ", *rules)
    )
    .drop(
        "_customer_id_exists",
        "_product_id_exists",
        "_warehouse_id_exists"
    )
)


# ==========================================
# DEDUPLICATION
# ==========================================

invalid = validated.filter(
    F.col("dq_reason") != ""
)

valid = (
    validated
    .filter(F.col("dq_reason") == "")
    .withColumn(
        "_hash",
        F.sha2(
            F.to_json(
                F.struct(*EVENT_COLUMNS),
                options={
                    "ignoreNullFields": "false",
                    "timeZone": "UTC"
                }
            ),
            256
        )
    )
)

variants = valid.groupBy("event_id").agg(
    F.countDistinct("_hash").alias("_variants")
)

window = (
    Window.partitionBy("event_id")
    .orderBy(
        F.col("ingested_at").desc_nulls_last(),
        F.col("source_file").asc_nulls_last(),
        F.col("_hash").asc()
    )
)

ranked = (
    valid.join(variants, "event_id")
    .withColumn(
        "_rank",
        F.row_number().over(window)
    )
    .withColumn(
        "dq_reason",

        F.when(
            F.col("_variants") > 1,
            "CONFLICTING_EVENT_ID"
        )
        .when(
            F.col("_rank") > 1,
            "DUPLICATE_EVENT_ID"
        )
        .otherwise("")
    )
    .select(*validated.columns)
)

classified = (
    ranked.unionByName(invalid)
    .withColumn(
        "etl_processed_at",
        F.current_timestamp()
    )
    .withColumn(
        "dq_status",

        F.when(
            F.col("dq_reason") == "",
            "ACCEPTED"
        ).otherwise("REJECTED")
    )
)


# ==========================================
# MATERIALIZE AUDIT AND QUARANTINE
# ==========================================

def save_snapshot(df, target):

    df.createOrReplaceTempView("etl_stage")

    spark.sql(f"""
        CREATE OR REPLACE TABLE {target}
        USING DELTA
        AS SELECT * FROM etl_stage
    """)


save_snapshot(
    classified,
    "commerceiq.operations.phase8_classified"
)

audit = spark.table(
    "commerceiq.operations.phase8_classified"
)

rejected = audit.filter(
    F.col("dq_status") == "REJECTED"
)

save_snapshot(
    rejected,
    "commerceiq.operations.rejected_events"
)

# Stop downstream processing on invalid or
# conflicting source records.

serious_rejections = rejected.filter(
    F.col("dq_reason") != "DUPLICATE_EVENT_ID"
).count()

assert serious_rejections == 0, (
    "Data quality failure: inspect "
    "commerceiq.operations.rejected_events"
)


# ==========================================
# LOAD SILVER
# ==========================================

accepted = audit.filter(
    F.col("dq_status") == "ACCEPTED"
)

for pipeline in PIPELINES:

    target = f"commerceiq.silver.{pipeline}"

    columns = spark.table(target).columns

    clean = (
        accepted
        .filter(F.col("pipeline") == pipeline)
        .select(*columns)
    )

    clean.createOrReplaceTempView("silver_stage")

    spark.sql(f"""
        INSERT OVERWRITE TABLE {target}
        SELECT * FROM silver_stage
    """)

    print(
        pipeline,
        "Silver events:",
        spark.table(target).count()
    )


# ==========================================
# RECONCILIATION
# ==========================================

silver = spark.table(
    "commerceiq.silver.all_events"
)

assert audit.count() == (
    silver.count() + rejected.count()
)

assert silver.count() == (
    silver.select("event_id").distinct().count()
)

print("Input events:", audit.count())
print("Accepted events:", silver.count())
print("Rejected events:", rejected.count())

print("\nTASK 2: SILVER ETL COMPLETED")
