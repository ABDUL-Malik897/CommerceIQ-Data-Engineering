# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW CATALOGS;
# MAGIC

# COMMAND ----------

print("CommerceIQ - Databricks Data Engineering")

print("Spark Version:", spark.version)

display(spark.range(1, 6))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     current_catalog() AS active_catalog,
# MAGIC     current_schema() AS active_schema,
# MAGIC     current_user() AS active_user;

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

print("PySpark available")
print("Spark SQL available")
print("Delta Lake API available")

display(
    spark.range(5).select(
        F.col("id"),
        (F.col("id") * 10).alias("value")
    )
)

print("PHASE 1 ENVIRONMENT CHECK PASSED")

# COMMAND ----------


import random

from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

HISTORICAL_CARTS = 2000
STREAMING_CARTS = 100
TOTAL_CUSTOMERS = 500

SEED = 42

rng = random.Random(SEED)

ANCHOR_TIME = datetime.now(timezone.utc).replace(
    microsecond=0
)


# ==========================================
# WAREHOUSE MASTER DATA
# ==========================================

warehouses = [
    ("W001", "Lucknow Central", "Lucknow", "North"),
    ("W002", "Delhi Central", "Delhi", "North"),
    ("W003", "Mumbai Central", "Mumbai", "West"),
    ("W004", "Kanpur Central", "Kanpur", "North"),
    ("W005", "Bangalore Central", "Bangalore", "South"),
    ("W006", "Pune Central", "Pune", "West"),
]

warehouse_schema = """
    warehouse_id STRING,
    warehouse_name STRING,
    city STRING,
    region STRING
"""

warehouses_df = spark.createDataFrame(
    warehouses,
    schema=warehouse_schema
)


# ==========================================
# PRODUCT MASTER DATA
# ==========================================

products = [
    ("P001", "Laptop", "Electronics", 45000),
    ("P002", "Smartphone", "Electronics", 25000),
    ("P003", "Headphones", "Electronics", 2000),
    ("P004", "Keyboard", "Accessories", 1500),
    ("P005", "Smartwatch", "Electronics", 4000),
    ("P006", "Monitor", "Electronics", 12000),
    ("P007", "Mouse", "Accessories", 800),
    ("P008", "Running Shoes", "Fashion", 2500),
    ("P009", "Backpack", "Fashion", 1200),
    ("P010", "Bluetooth Speaker", "Electronics", 3000),
    ("P011", "T-Shirt", "Fashion", 700),
    ("P012", "Power Bank", "Accessories", 1800),
]

product_schema = """
    product_id STRING,
    product_name STRING,
    category STRING,
    base_price BIGINT
"""

products_df = spark.createDataFrame(
    products,
    schema=product_schema
)


# ==========================================
# CUSTOMER MASTER DATA
# ==========================================

locations = [
    ("Lucknow", "226001"),
    ("Delhi", "110001"),
    ("Mumbai", "400001"),
    ("Kanpur", "208001"),
    ("Bangalore", "560001"),
    ("Pune", "411001"),
]

customers = []

for i in range(1, TOTAL_CUSTOMERS + 1):

    city, pincode = rng.choice(locations)

    customers.append((
        f"C{i:04d}",
        f"Customer_{i:04d}",
        city,
        pincode,
        rng.choice(["New", "Returning", "Premium"])
    ))

customer_schema = """
    customer_id STRING,
    customer_name STRING,
    city STRING,
    pincode STRING,
    customer_segment STRING
"""

customers_df = spark.createDataFrame(
    customers,
    schema=customer_schema
)


# ==========================================
# COMMON EVENT SCHEMA
# ==========================================

event_schema = """
    event_id STRING,
    cart_id STRING,
    customer_id STRING,
    product_id STRING,
    warehouse_id STRING,
    pipeline STRING,
    event_type STRING,
    event_time TIMESTAMP,
    event_seq INT,
    source_mode STRING,
    city STRING,
    channel STRING,
    quantity INT,
    currency STRING,
    cart_price BIGINT,
    checkout_price BIGINT,
    price_change_pct INT,
    demand_score INT,
    pricing_reason STRING,
    shipping_cost BIGINT,
    delivery_days INT,
    stock_available INT,
    delivery_serviceable BOOLEAN,
    payment_method STRING,
    order_id STRING,
    order_value BIGINT,
    reason STRING
"""

warehouse_by_city = {
    row[2]: row[0]
    for row in warehouses
}

print("MASTER DATA CREATED SUCCESSFULLY")

print("Customers:", len(customers))
print("Products:", len(products))
print("Warehouses:", len(warehouses))
print("Event schema: Ready")


# COMMAND ----------


# ==========================================
# CUSTOMER JOURNEY GENERATOR
# ==========================================

def generate_cart(rng, number, source, start_time):

    prefix = "B" if source == "batch" else "L"

    cart_id = f"{prefix}-CART-{number:05d}"

    customer = rng.choice(customers)

    customer_id = customer[0]
    city = customer[2]

    product = rng.choice(products)

    product_id = product[0]
    base_price = product[3]

    warehouse_id = warehouse_by_city[city]

    quantity = rng.randint(1, 3)

    channel = rng.choice([
        "Web", "Android", "iOS"
    ])

    payment_method = rng.choice([
        "UPI",
        "Credit Card",
        "Debit Card",
        "Net Banking"
    ])

    # Dynamic pricing logic

    demand_score = rng.randint(1, 100)

    if rng.random() < 0.20:

        price_change = rng.choice([-15, -10, -5])
        pricing_reason = "Promotional discount"

    elif demand_score >= 85:

        price_change = rng.choice([20, 30])
        pricing_reason = "High demand"

    elif demand_score >= 65:

        price_change = rng.choice([5, 10])
        pricing_reason = "Moderate demand"

    else:

        price_change = 0
        pricing_reason = "Stable demand"

    checkout_price = round(
        base_price * (100 + price_change) / 100
    )

    # Logistics data

    shipping_cost = rng.choice([
        0, 0, 49, 99, 149, 199, 299, 499
    ])

    delivery_days = rng.randint(1, 10)

    stock_available = rng.choice([
        0, 1, 5, 10, 25, 50, 100
    ])

    delivery_serviceable = rng.random() >= 0.03

    events = []

    # Common event builder

    def add_event(pipeline, event_type, **values):

        seq = len(events) + 1

        event = {
            "event_id": f"{cart_id}-E{seq:02d}",
            "cart_id": cart_id,
            "customer_id": customer_id,
            "product_id": product_id,
            "warehouse_id": warehouse_id,
            "pipeline": pipeline,
            "event_type": event_type,
            "event_time": start_time + timedelta(
                seconds=seq * 5
            ),
            "event_seq": seq,
            "source_mode": source,
            "city": city,
            "channel": channel,
            "quantity": quantity,
            "currency": "INR",
            "cart_price": None,
            "checkout_price": None,
            "price_change_pct": None,
            "demand_score": None,
            "pricing_reason": None,
            "shipping_cost": None,
            "delivery_days": None,
            "stock_available": None,
            "delivery_serviceable": None,
            "payment_method": None,
            "order_id": None,
            "order_value": None,
            "reason": None
        }

        event.update(values)

        events.append(event)


    # ======================================
    # PIPELINE 1: ORDER EVENTS
    # ======================================

    add_event(
        "orders",
        "cart_added",
        cart_price=base_price
    )


    # ======================================
    # PIPELINE 2: DYNAMIC PRICING EVENTS
    # ======================================

    add_event(
        "pricing",
        "price_updated",
        cart_price=base_price,
        checkout_price=checkout_price,
        price_change_pct=price_change,
        demand_score=demand_score,
        pricing_reason=pricing_reason
    )


    # ======================================
    # PIPELINE 3: LOGISTICS EVENTS
    # ======================================

    add_event(
        "logistics",
        "delivery_quote",
        shipping_cost=shipping_cost,
        delivery_days=delivery_days,
        stock_available=stock_available,
        delivery_serviceable=delivery_serviceable
    )


    # ======================================
    # CUSTOMER DROP-OFF SIMULATION
    # ======================================

    reason = None

    if not delivery_serviceable:

        reason = "Delivery unavailable"

    elif stock_available < quantity:

        reason = "Out of stock"

    elif price_change >= 20 and rng.random() < 0.65:

        reason = "Price increase"

    elif shipping_cost >= 299 and rng.random() < 0.60:

        reason = "High shipping cost"

    elif delivery_days >= 7 and rng.random() < 0.55:

        reason = "Long delivery time"

    elif rng.random() < 0.10:

        reason = "Other reasons"


    # Some customers leave silently

    if reason is not None:

        if rng.random() < 0.80:

            add_event(
                "orders",
                "cart_exit",
                reason=reason
            )

        return events


    # Customer proceeds to checkout

    add_event(
        "orders",
        "checkout_started",
        checkout_price=checkout_price
    )


    # Checkout abandonment

    if rng.random() < 0.08:

        add_event(
            "orders",
            "cart_exit",
            reason="Checkout abandoned"
        )

        return events


    # Payment attempted

    add_event(
        "orders",
        "payment_attempted",
        payment_method=payment_method
    )


    # Payment failure

    if rng.random() < 0.15:

        add_event(
            "orders",
            "payment_failed",
            payment_method=payment_method,
            reason="Payment failure"
        )

        return events


    # Payment successful

    add_event(
        "orders",
        "payment_success",
        payment_method=payment_method
    )


    # Order confirmed

    order_id = f"{prefix}-ORD-{number:05d}"

    order_value = (
        checkout_price * quantity
        + shipping_cost
    )

    add_event(
        "orders",
        "order_confirmed",
        order_id=order_id,
        order_value=order_value,
        payment_method=payment_method
    )


    # Shipment created

    add_event(
        "logistics",
        "shipment_created",
        order_id=order_id
    )

    return events


# ==========================================
# HISTORICAL BATCH DATA GENERATION
# ==========================================

historical_rng = random.Random(42)

historical_journeys = []

for i in range(1, HISTORICAL_CARTS + 1):

    start_time = ANCHOR_TIME - timedelta(
        days=historical_rng.randint(2, 30),
        hours=historical_rng.randint(0, 23),
        minutes=historical_rng.randint(0, 59)
    )

    historical_journeys.append(
        generate_cart(
            historical_rng,
            i,
            "batch",
            start_time
        )
    )

historical_events = [
    event
    for journey in historical_journeys
    for event in journey
]

historical_events_df = spark.createDataFrame(
    historical_events,
    schema=event_schema
)


# ==========================================
# STREAMING SEED DATA GENERATION
# ==========================================

live_rng = random.Random(84)

live_journeys = []

for i in range(1, STREAMING_CARTS + 1):

    start_time = ANCHOR_TIME + timedelta(
        seconds=i * 15
    )

    live_journeys.append(
        generate_cart(
            live_rng,
            i,
            "stream",
            start_time
        )
    )

live_seed_events = [
    event
    for journey in live_journeys
    for event in journey
]

live_seed_df = spark.createDataFrame(
    live_seed_events,
    schema=event_schema
)


# ==========================================
# GENERATION SUMMARY
# ==========================================

print("DATA GENERATION COMPLETED")

print("-" * 45)

print("Historical carts:", HISTORICAL_CARTS)
print("Historical events:", len(historical_events))

print("Streaming carts:", STREAMING_CARTS)
print("Streaming seed events:", len(live_seed_events))

print("-" * 45)

print(
    "Total events:",
    len(historical_events) + len(live_seed_events)
)


# COMMAND ----------

display(historical_events_df.limit(20))

# COMMAND ----------

display(
    historical_events_df
    .filter(F.col("cart_id") == "B-CART-00001")
    .select(
        "cart_id",
        "event_seq",
        "pipeline",
        "event_type",
        "cart_price",
        "checkout_price",
        "shipping_cost",
        "delivery_days",
        "reason"
    )
    .orderBy("event_seq")
)

# COMMAND ----------

display(
    historical_events_df
    .groupBy("pipeline", "event_type")
    .count()
    .orderBy("pipeline", "event_type")
)

# COMMAND ----------


# ==========================================
# PHASE 2 DATA VALIDATION
# ==========================================

all_journeys = historical_journeys + live_journeys

all_events = historical_events + live_seed_events

valid_customers = {row[0] for row in customers}
valid_products = {row[0] for row in products}
valid_warehouses = {row[0] for row in warehouses}


# Check 1: Unique event identifiers

event_ids = [
    event["event_id"]
    for event in all_events
]

assert len(event_ids) == len(set(event_ids))

print("PASS 1: Unique event identifiers")


# Check 2: Referential integrity

for event in all_events:

    assert event["customer_id"] in valid_customers

    assert event["product_id"] in valid_products

    assert event["warehouse_id"] in valid_warehouses

print("PASS 2: Referential integrity")


# Check 3: Correct number of carts

assert len(historical_journeys) == 2000

assert len(live_journeys) == 100

cart_ids = {
    event["cart_id"]
    for event in all_events
}

assert len(cart_ids) == 2100

print("PASS 3: Correct historical and streaming carts")


# Check 4: All three pipelines exist

expected_pipelines = {
    "orders",
    "logistics",
    "pricing"
}

assert {
    e["pipeline"] for e in historical_events
} == expected_pipelines

assert {
    e["pipeline"] for e in live_seed_events
} == expected_pipelines

print("PASS 4: All three pipelines available")


# Check 5: Correct event sequence

for journey in all_journeys:

    assert journey[0]["event_type"] == "cart_added"

    sequences = [
        event["event_seq"]
        for event in journey
    ]

    assert sequences == list(
        range(1, len(journey) + 1)
    )

    timestamps = [
        event["event_time"]
        for event in journey
    ]

    assert timestamps == sorted(timestamps)

    assert len({
        event["cart_id"]
        for event in journey
    }) == 1

print("PASS 5: Correct customer journey sequencing")


# Check 6: Order and payment consistency

purchases = 0

for journey in all_journeys:

    by_type = {
        event["event_type"]: event
        for event in journey
    }

    if "order_confirmed" in by_type:

        purchases += 1

        assert "payment_success" in by_type

        assert "payment_failed" not in by_type

        assert "shipment_created" in by_type

        order = by_type["order_confirmed"]

        pricing = by_type["price_updated"]

        logistics = by_type["delivery_quote"]

        expected_value = (
            pricing["checkout_price"]
            * order["quantity"]
            + logistics["shipping_cost"]
        )

        assert order["order_value"] == expected_value

        assert logistics["delivery_serviceable"]

        assert (
            logistics["stock_available"]
            >= order["quantity"]
        )

assert purchases > 0

assert purchases < len(all_journeys)

print("PASS 6: Payment and order consistency")


# Check 7: Historical cohort maturity

cutoff = ANCHOR_TIME - timedelta(hours=24)

assert all(
    journey[0]["event_time"] < cutoff
    for journey in historical_journeys
)

print("PASS 7: Historical carts are older than 24 hours")


# Check 8: Spark DataFrame verification

summary = (
    historical_events_df
    .unionByName(live_seed_df)
    .groupBy("source_mode")
    .agg(
        F.count("*").alias("total_events"),
        F.countDistinct("event_id").alias("unique_events"),
        F.countDistinct("cart_id").alias("unique_carts"),
        F.countDistinct("pipeline").alias("pipelines")
    )
)

results = {
    row["source_mode"]: row.asDict()
    for row in summary.collect()
}

assert results["batch"]["unique_carts"] == 2000

assert results["stream"]["unique_carts"] == 100

for row in results.values():

    assert row["total_events"] == row["unique_events"]

    assert row["pipelines"] == 3

print("PASS 8: Spark DataFrame validation")

print("\n" + "=" * 45)
print("ALL 8 PHASE 2 VALIDATION CHECKS PASSED")
print("=" * 45)

display(summary)


# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS commerceiq
# MAGIC COMMENT 'E-commerce real-time and batch data engineering platform';

# COMMAND ----------

CATALOG = "commerceiq"

schemas = {
    "source": "Original source datasets and landing files",
    "bronze": "Raw batch and streaming ingestion",
    "silver": "Cleaned and validated datasets",
    "gold": "Dimensional models and business analytics",
    "operations": "Pipeline checkpoints and monitoring"
}

for name, description in schemas.items():

    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS
        {CATALOG}.{name}
        COMMENT '{description}'
    """)

    print(f"CREATED OR VERIFIED: {CATALOG}.{name}")

print("\nALL FIVE SCHEMAS READY")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN commerceiq;

# COMMAND ----------

source_datasets = {
    "customers": customers_df,
    "products": products_df,
    "warehouses": warehouses_df,
    "historical_events": historical_events_df,
    "live_seed_events": live_seed_df
}

for table_name, dataframe in source_datasets.items():

    temp_view = f"commerceiq_temp_{table_name}"

    dataframe.createOrReplaceTempView(temp_view)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        commerceiq.source.{table_name}
        USING DELTA
        AS SELECT * FROM {temp_view}
    """)

    print(f"READY: commerceiq.source.{table_name}")

print("\nALL FIVE DELTA TABLES READY")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN commerceiq.source;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS records
# MAGIC FROM commerceiq.source.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'products', COUNT(*)
# MAGIC FROM commerceiq.source.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'warehouses', COUNT(*)
# MAGIC FROM commerceiq.source.warehouses
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'historical_carts', COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.source.historical_events
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'streaming_carts', COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.source.live_seed_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.source.customers
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL commerceiq.source.historical_events;

# COMMAND ----------

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    commerceiq.source.landing
    COMMENT 'Incoming historical and streaming data'
""")

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    commerceiq.operations.streaming_state
    COMMENT 'Streaming checkpoints and schema metadata'
""")

print("BOTH MANAGED VOLUMES READY")

# COMMAND ----------


LANDING = "/Volumes/commerceiq/source/landing"

STATE = "/Volumes/commerceiq/operations/streaming_state"

PIPELINES = [
    "orders",
    "logistics",
    "pricing"
]

directories = [
    f"{LANDING}/batch"
]

for pipeline in PIPELINES:

    directories.extend([
        f"{LANDING}/stream/{pipeline}",
        f"{STATE}/checkpoints/{pipeline}",
        f"{STATE}/schemas/{pipeline}"
    ])

for path in directories:

    assert dbutils.fs.mkdirs(path)

    print(f"READY: {path}")

print("\nDATA LAKE DIRECTORIES CREATED")


# COMMAND ----------


BATCH_PATH = f"{LANDING}/batch/historical_events"

batch_entries = dbutils.fs.ls(
    f"{LANDING}/batch"
)

existing_names = {
    item.name.rstrip("/")
    for item in batch_entries
}

if "historical_events" not in existing_names:

    (
        spark.table(
            "commerceiq.source.historical_events"
        )
        .coalesce(1)
        .write
        .mode("append")
        .option("header", "true")
        .csv(BATCH_PATH)
    )

    print("HISTORICAL CSV EXPORTED SUCCESSFULLY")

else:

    print("HISTORICAL CSV ALREADY EXISTS")

print("Storage path:", BATCH_PATH)

display(dbutils.fs.ls(BATCH_PATH))


# COMMAND ----------

batch_preview_df = (
    spark.read
    .option("header", "true")
    .schema(
        spark.table(
            "commerceiq.source.historical_events"
        ).schema
    )
    .csv(BATCH_PATH)
)

display(batch_preview_df.limit(10))

# COMMAND ----------


from pyspark.sql import functions as F


# ==========================================
# CHECK 1: CATALOG AND SCHEMAS
# ==========================================

actual_schemas = {
    row[0]
    for row in spark.sql(
        "SHOW SCHEMAS IN commerceiq"
    ).collect()
}

expected_schemas = {
    "source",
    "bronze",
    "silver",
    "gold",
    "operations"
}

assert expected_schemas.issubset(actual_schemas)

print("PASS 1: Catalog and five schemas verified")


# ==========================================
# CHECK 2: MASTER DATA COUNTS
# ==========================================

expected_counts = {
    "customers": 500,
    "products": 12,
    "warehouses": 6
}

for name, expected in expected_counts.items():

    actual = spark.table(
        f"commerceiq.source.{name}"
    ).count()

    assert actual == expected, (
        f"{name}: expected {expected}, got {actual}"
    )

    print(f"  {name}: {actual}")

print("PASS 2: Master data counts verified")


# ==========================================
# CHECK 3: HISTORICAL CARTS
# ==========================================

historical = spark.table(
    "commerceiq.source.historical_events"
)

historical_summary = historical.agg(
    F.count("*").alias("events"),
    F.countDistinct("event_id").alias("unique_events"),
    F.countDistinct("cart_id").alias("carts")
).first()

assert historical_summary["carts"] == 2000

assert (
    historical_summary["events"]
    == historical_summary["unique_events"]
)

print("PASS 3: Historical data verified")


# ==========================================
# CHECK 4: STREAMING SEED CARTS
# ==========================================

stream_seed = spark.table(
    "commerceiq.source.live_seed_events"
)

stream_summary = stream_seed.agg(
    F.count("*").alias("events"),
    F.countDistinct("event_id").alias("unique_events"),
    F.countDistinct("cart_id").alias("carts")
).first()

assert stream_summary["carts"] == 100

assert (
    stream_summary["events"]
    == stream_summary["unique_events"]
)

print("PASS 4: Streaming seed data verified")


# ==========================================
# CHECK 5: DELTA LAKE FORMAT
# ==========================================

for name in [
    "customers",
    "products",
    "warehouses",
    "historical_events",
    "live_seed_events"
]:

    detail = spark.sql(f"""
        DESCRIBE DETAIL commerceiq.source.{name}
    """).first()

    assert detail["format"] == "delta"

print("PASS 5: All five tables use Delta Lake")


# ==========================================
# CHECK 6: MANAGED VOLUMES
# ==========================================

dbutils.fs.ls(LANDING)
dbutils.fs.ls(STATE)

print("PASS 6: Managed volumes accessible")


# ==========================================
# CHECK 7: STREAMING DIRECTORIES
# ==========================================

for pipeline in PIPELINES:

    dbutils.fs.ls(
        f"{LANDING}/stream/{pipeline}"
    )

    dbutils.fs.ls(
        f"{STATE}/checkpoints/{pipeline}"
    )

    dbutils.fs.ls(
        f"{STATE}/schemas/{pipeline}"
    )

print("PASS 7: Streaming directories verified")


# ==========================================
# CHECK 8: HISTORICAL CSV INTEGRITY
# ==========================================

raw_csv = (
    spark.read
    .option("header", "true")
    .schema(historical.schema)
    .csv(BATCH_PATH)
)

assert raw_csv.count() == historical_summary["events"]

assert (
    raw_csv.select("event_id")
    .exceptAll(historical.select("event_id"))
    .limit(1)
    .count() == 0
)

assert (
    historical.select("event_id")
    .exceptAll(raw_csv.select("event_id"))
    .limit(1)
    .count() == 0
)

print("PASS 8: Historical CSV integrity verified")


# ==========================================
# FINAL REPORT
# ==========================================

print("\n" + "=" * 50)

print("COMMERCEIQ PHASE 3 COMPLETED")

print("Catalog: commerceiq")
print("Project schemas: 5")
print("Source Delta tables: 5")
print("Managed volumes: 2")

print(
    "Historical events:",
    historical_summary["events"]
)

print(
    "Streaming seed events:",
    stream_summary["events"]
)

print("Validation checks: 8/8 PASSED")

print("=" * 50)


# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "commerceiq"

LANDING = "/Volumes/commerceiq/source/landing"

STATE = "/Volumes/commerceiq/operations/streaming_state"

ORDER_INPUT = f"{LANDING}/stream/orders"

ORDER_CHECKPOINT = f"{STATE}/checkpoints/orders"

ORDER_SCHEMA_PATH = f"{STATE}/schemas/orders"

ORDER_TABLE = "commerceiq.bronze.orders_stream"

SEED_TABLE = "commerceiq.source.live_seed_events"

EVENT_SCHEMA = spark.table(SEED_TABLE).schema

dbutils.fs.ls(ORDER_INPUT)
dbutils.fs.ls(ORDER_CHECKPOINT)

print("ORDER PIPELINE CONFIGURATION READY")

print("Input:", ORDER_INPUT)
print("Checkpoint:", ORDER_CHECKPOINT)
print("Destination:", ORDER_TABLE)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS commerceiq.operations.replay_clock (
# MAGIC     wave INT NOT NULL,
# MAGIC     replay_at TIMESTAMP NOT NULL
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------


# ==========================================
# REUSABLE STREAMING EVENT PRODUCER
# ==========================================

def get_replay_events(pipeline, wave):

    assert pipeline in [
        "orders", "logistics", "pricing"
    ]

    assert wave in [1, 2]

    lower = (wave - 1) * 50 + 1
    upper = wave * 50

    seed = (
        spark.table(SEED_TABLE)
        .filter(F.col("pipeline") == pipeline)
        .withColumn(
            "cart_number",
            F.regexp_extract(
                "cart_id", r"(\d+)$", 1
            ).cast("int")
        )
        .filter(
            F.col("cart_number").between(lower, upper)
        )
        .drop("cart_number")
    )

    clock = (
        spark.table(
            "commerceiq.operations.replay_clock"
        )
        .filter(F.col("wave") == wave)
        .select("replay_at")
    )

    # Simulate event times shortly before publication.
    # Use the same clock for all three pipelines.

    return (
        seed.crossJoin(clock)
        .withColumn(
            "event_time",
            F.expr(
                """
                timestampadd(
                    SECOND,
                    event_seq * 5 - 60,
                    replay_at
                )
                """
            )
        )
        .drop("replay_at")
    )


def publish_wave(pipeline, wave):

    assert pipeline in [
        "orders", "logistics", "pricing"
    ]

    assert wave in [1, 2]

    # Create a stable timestamp for this wave.
    # Existing timestamps are not replaced.

    spark.sql(f"""
        MERGE INTO commerceiq.operations.replay_clock AS t

        USING (
            SELECT
                {wave} AS wave,
                date_trunc(
                    'SECOND',
                    current_timestamp()
                ) AS replay_at
        ) AS s

        ON t.wave = s.wave

        WHEN NOT MATCHED THEN
            INSERT (wave, replay_at)
            VALUES (s.wave, s.replay_at)
    """)

    events = get_replay_events(
        pipeline, wave
    )

    rows = (
        events
        .orderBy("cart_id", "event_seq")
        .select(
            F.to_json(
                F.struct(*EVENT_SCHEMA.fieldNames()),
                options={
                    "timeZone": "UTC",
                    "timestampFormat":
                        "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
                    "ignoreNullFields": "false"
                }
            ).alias("json")
        )
        .collect()
    )

    assert len(rows) > 0

    payload = "\n".join(
        row["json"] for row in rows
    ) + "\n"

    directory = f"{LANDING}/stream/{pipeline}"

    filename = f"wave_{wave:02d}.json"

    path = f"{directory}/{filename}"

    existing = {
        item.name
        for item in dbutils.fs.ls(directory)
    }

    # Never overwrite an already published input file.

    if filename in existing:

        print("Wave already published:", path)

    else:

        assert dbutils.fs.put(
            path,
            payload,
            False
        )

        print("NEW STREAMING FILE CREATED")

    print("Pipeline:", pipeline)
    print("Wave:", wave)
    print("Events:", len(rows))
    print("File:", path)

    return len(rows)


print("REUSABLE EVENT PRODUCER READY")


# COMMAND ----------

wave1_expected = publish_wave("orders", 1)

display(
    dbutils.fs.ls(ORDER_INPUT)
)

# COMMAND ----------

print(
    dbutils.fs.head(
        f"{ORDER_INPUT}/wave_01.json",
        1500
    )
)

# COMMAND ----------


# ==========================================
# REUSABLE AUTO LOADER INGESTION ENGINE
# ==========================================

def build_stream(pipeline):

    input_path = (
        f"{LANDING}/stream/{pipeline}"
    )

    schema_path = (
        f"{STATE}/schemas/{pipeline}"
    )

    streaming_df = (
        spark.readStream

        .format("cloudFiles")

        .option("cloudFiles.format", "json")

        .option(
            "cloudFiles.schemaLocation",
            schema_path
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

        .load(input_path)
    )

    enriched_df = (
        streaming_df
        .select(
            "*",
            F.col("_metadata.file_path")
            .alias("source_file")
        )
        .withColumn(
            "ingested_at",
            F.current_timestamp()
        )
        .withColumn(
            "ingestion_date",
            F.current_date()
        )
        .withColumn(
            "ingestion_method",
            F.lit("auto_loader")
        )
    )

    return enriched_df


orders_stream_df = build_stream("orders")

assert orders_stream_df.isStreaming

print("AUTO LOADER CONFIGURED")
print("Is Streaming:", orders_stream_df.isStreaming)

orders_stream_df.printSchema()


# COMMAND ----------


# ==========================================
# REUSABLE STRUCTURED STREAMING WRITER
# ==========================================

def run_stream(pipeline):

    target = (
        f"commerceiq.bronze.{pipeline}_stream"
    )

    checkpoint = (
        f"{STATE}/checkpoints/{pipeline}"
    )

    stream_df = build_stream(pipeline)

    query = (
        stream_df.writeStream

        .format("delta")

        .outputMode("append")

        .option(
            "checkpointLocation",
            checkpoint
        )

        .trigger(availableNow=True)

        .toTable(target)
    )

    print("STREAMING QUERY STARTED")

    query.awaitTermination()

    print("STREAMING QUERY COMPLETED")

    print("Target:", target)
    print("Query active:", query.isActive)

    return query


order_query_1 = run_stream("orders")


# COMMAND ----------

wave1_actual = spark.table(
    ORDER_TABLE
).count()

assert wave1_actual == wave1_expected

assert (
    spark.table(ORDER_TABLE)
    .select("cart_id")
    .distinct()
    .count()
    == 50
)

print("EXPECTED EVENTS:", wave1_expected)

print("INGESTED EVENTS:", wave1_actual)

print("FIRST 50 CARTS INGESTED SUCCESSFULLY")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_id,
# MAGIC     cart_id,
# MAGIC     event_type,
# MAGIC     event_time,
# MAGIC     ingested_at,
# MAGIC     ingestion_method
# MAGIC FROM commerceiq.bronze.orders_stream
# MAGIC ORDER BY cart_id, event_seq
# MAGIC LIMIT 20;

# COMMAND ----------

wave2_expected = publish_wave("orders", 2)

display(
    dbutils.fs.ls(ORDER_INPUT)
)

# COMMAND ----------

order_query_2 = run_stream("orders")

# COMMAND ----------

wave2_actual = spark.table(
    ORDER_TABLE
).count()

expected_total = (
    wave1_expected + wave2_expected
)

new_events = (
    wave2_actual - wave1_actual
)

assert new_events == wave2_expected

assert wave2_actual == expected_total

print("FIRST WAVE EVENTS:", wave1_actual)

print("NEW WAVE EVENTS:", new_events)

print("TOTAL EVENTS:", wave2_actual)

print("INCREMENTAL INGESTION VERIFIED")

# COMMAND ----------

before_restart = spark.table(
    ORDER_TABLE
).count()

order_query_3 = run_stream("orders")

after_restart = spark.table(
    ORDER_TABLE
).count()

assert before_restart == after_restart

print("BEFORE RESTART:", before_restart)

print("AFTER RESTART:", after_restart)

print(
    "DUPLICATE EVENTS ADDED:",
    after_restart - before_restart
)

print("CHECKPOINT RESTART TEST PASSED")

# COMMAND ----------

display(
    dbutils.fs.ls(ORDER_CHECKPOINT)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_type,
# MAGIC     COUNT(*) AS total_events,
# MAGIC     COUNT(DISTINCT cart_id) AS unique_carts
# MAGIC FROM commerceiq.bronze.orders_stream
# MAGIC GROUP BY event_type
# MAGIC ORDER BY total_events DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN event_type = 'cart_added'
# MAGIC         THEN cart_id
# MAGIC     END) AS total_carts,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN event_type = 'checkout_started'
# MAGIC         THEN cart_id
# MAGIC     END) AS checkout_started,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN event_type = 'payment_attempted'
# MAGIC         THEN cart_id
# MAGIC     END) AS payment_attempted,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN event_type = 'payment_success'
# MAGIC         THEN cart_id
# MAGIC     END) AS payment_success,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN event_type = 'order_confirmed'
# MAGIC         THEN cart_id
# MAGIC     END) AS purchased
# MAGIC
# MAGIC FROM commerceiq.bronze.orders_stream;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     reason,
# MAGIC     COUNT(DISTINCT cart_id) AS affected_carts
# MAGIC FROM commerceiq.bronze.orders_stream
# MAGIC WHERE reason IS NOT NULL
# MAGIC GROUP BY reason
# MAGIC ORDER BY affected_carts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY commerceiq.bronze.orders_stream;

# COMMAND ----------


# ==========================================
# PHASE 4 FINAL VALIDATION
# ==========================================

orders = spark.table(
    "commerceiq.bronze.orders_stream"
)

expected = (
    spark.table(SEED_TABLE)
    .filter(F.col("pipeline") == "orders")
)

summary = orders.agg(

    F.count("*").alias("events"),

    F.countDistinct("event_id")
    .alias("unique_events"),

    F.countDistinct("cart_id")
    .alias("carts"),

    F.countDistinct("source_file")
    .alias("files")

).first()


# CHECK 1: Streaming DataFrame

assert orders_stream_df.isStreaming

print("PASS 1: Genuine streaming DataFrame")


# CHECK 2: All 100 streaming carts

assert summary["carts"] == 100

print("PASS 2: All 100 carts ingested")


# CHECK 3: Correct event count

assert summary["events"] == expected.count()

print("PASS 3: Expected event count matches")


# CHECK 4: Unique event identifiers

assert (
    summary["events"]
    == summary["unique_events"]
)

print("PASS 4: No duplicate event IDs")


# CHECK 5: Only order events

assert (
    orders.filter(
        F.col("pipeline").isNull()
        | (F.col("pipeline") != "orders")
    ).count()
    == 0
)

print("PASS 5: Correct pipeline isolation")


# CHECK 6: Both source files ingested

assert summary["files"] == 2

print("PASS 6: Both source files ingested")


# CHECK 7: Ingestion metadata

assert (
    orders.filter(
        F.col("event_time").isNull()
        | F.col("ingested_at").isNull()
        | F.col("source_file").isNull()
        | F.col("ingestion_method").isNull()
        | (
            F.col("ingestion_method")
            != "auto_loader"
        )
    ).count()
    == 0
)

if "_rescued_data" in orders.columns:

    assert (
        orders.filter(
            F.col("_rescued_data").isNotNull()
        ).count()
        == 0
    )

print("PASS 7: Ingestion metadata verified")


# CHECK 8: Exact source event ID matching

assert (
    expected.select("event_id")
    .exceptAll(orders.select("event_id"))
    .count()
    == 0
)

assert (
    orders.select("event_id")
    .exceptAll(expected.select("event_id"))
    .count()
    == 0
)

print("PASS 8: Source and target IDs match")


# CHECK 9: Delta Lake storage

detail = spark.sql("""
    DESCRIBE DETAIL commerceiq.bronze.orders_stream
""").first()

assert detail["format"] == "delta"

print("PASS 9: Delta Lake storage verified")


# CHECK 10: Incremental and restart tests

assert (
    wave2_actual - wave1_actual
    == wave2_expected
)

assert before_restart == after_restart

assert not order_query_3.isActive

print("PASS 10: Checkpoint and restart verified")


# ==========================================
# FINAL REPORT
# ==========================================

print("\n" + "=" * 50)

print("COMMERCEIQ PHASE 4 COMPLETED")

print("Pipeline: Orders")

print("Source: Auto Loader JSON")

print("Processing: Spark Structured Streaming")

print("Target: Bronze Delta table")

print("Unique carts:", summary["carts"])

print("Total events:", summary["events"])

print("Unique events:", summary["unique_events"])

print("Source files:", summary["files"])

print("Duplicate events: 0")

print("Validation: 10/10 PASSED")

print("=" * 50)


# COMMAND ----------

from pyspark.sql import functions as F

LOGISTICS_INPUT = (
    f"{LANDING}/stream/logistics"
)

LOGISTICS_CHECKPOINT = (
    f"{STATE}/checkpoints/logistics"
)

LOGISTICS_SCHEMA_PATH = (
    f"{STATE}/schemas/logistics"
)

LOGISTICS_TABLE = (
    "commerceiq.bronze.logistics_stream"
)

dbutils.fs.ls(LOGISTICS_INPUT)

dbutils.fs.ls(LOGISTICS_CHECKPOINT)

assert callable(publish_wave)
assert callable(build_stream)
assert callable(run_stream)

print("LOGISTICS CONFIGURATION READY")

print("Input:", LOGISTICS_INPUT)

print("Checkpoint:", LOGISTICS_CHECKPOINT)

print("Destination:", LOGISTICS_TABLE)

# COMMAND ----------

logistics_wave1_expected = publish_wave(
    "logistics", 1
)

display(
    dbutils.fs.ls(LOGISTICS_INPUT)
)

# COMMAND ----------

print(
    dbutils.fs.head(
        f"{LOGISTICS_INPUT}/wave_01.json",
        2000
    )
)

# COMMAND ----------

logistics_stream_df = build_stream(
    "logistics"
)

assert logistics_stream_df.isStreaming

print(
    "Is Streaming:",
    logistics_stream_df.isStreaming
)

logistics_query_1 = run_stream(
    "logistics"
)

print("FIRST LOGISTICS STREAM COMPLETED")

# COMMAND ----------

logistics_wave1_actual = spark.table(
    LOGISTICS_TABLE
).count()

assert (
    logistics_wave1_actual
    == logistics_wave1_expected
)

assert (
    spark.table(LOGISTICS_TABLE)
    .select("cart_id")
    .distinct()
    .count()
    == 50
)

print(
    "Expected events:",
    logistics_wave1_expected
)

print(
    "Ingested events:",
    logistics_wave1_actual
)

print("FIRST 50 LOGISTICS CARTS VERIFIED")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_id,
# MAGIC     cart_id,
# MAGIC     event_type,
# MAGIC     warehouse_id,
# MAGIC     shipping_cost,
# MAGIC     delivery_days,
# MAGIC     stock_available,
# MAGIC     delivery_serviceable,
# MAGIC     ingested_at
# MAGIC FROM commerceiq.bronze.logistics_stream
# MAGIC ORDER BY cart_id, event_seq
# MAGIC LIMIT 20;

# COMMAND ----------

# Publish Wave 2 safely if not already published

logistics_wave2_expected = publish_wave(
    "logistics", 2
)

# Execute streaming ingestion

logistics_query_2 = run_stream("logistics")

# Retrieve expected Wave 1 count

logistics_wave1_expected = get_replay_events(
    "logistics", 1
).count()

# Calculate actual counts from persisted data

logistics_df = spark.table(
    "commerceiq.bronze.logistics_stream"
)

logistics_wave1_actual = logistics_df.filter(
    F.col("source_file").endswith("wave_01.json")
).count()

new_logistics_events = logistics_df.filter(
    F.col("source_file").endswith("wave_02.json")
).count()

logistics_wave2_actual = logistics_df.count()

# Validate both waves

assert logistics_wave1_actual == logistics_wave1_expected

assert new_logistics_events == logistics_wave2_expected

assert logistics_wave2_actual == (
    logistics_wave1_expected + logistics_wave2_expected
)

print("First wave:", logistics_wave1_actual)

print("Second wave:", new_logistics_events)

print("Total events:", logistics_wave2_actual)

print("\nINCREMENTAL LOGISTICS INGESTION VERIFIED")

# COMMAND ----------

logistics_before_restart = spark.table(
    LOGISTICS_TABLE
).count()

logistics_query_3 = run_stream(
    "logistics"
)

logistics_after_restart = spark.table(
    LOGISTICS_TABLE
).count()

assert (
    logistics_before_restart
    == logistics_after_restart
)

print(
    "Before restart:",
    logistics_before_restart
)

print(
    "After restart:",
    logistics_after_restart
)

print(
    "Duplicate events added:",
    logistics_after_restart
    - logistics_before_restart
)

print("LOGISTICS CHECKPOINT TEST PASSED")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_type,
# MAGIC     COUNT(*) AS total_events,
# MAGIC     COUNT(DISTINCT cart_id) AS unique_carts
# MAGIC FROM commerceiq.bronze.logistics_stream
# MAGIC GROUP BY event_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_delivery_quotes,
# MAGIC
# MAGIC     ROUND(AVG(shipping_cost), 2)
# MAGIC         AS average_shipping_cost,
# MAGIC
# MAGIC     ROUND(AVG(delivery_days), 2)
# MAGIC         AS average_estimated_delivery_days,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN stock_available < quantity
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS insufficient_stock_carts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN delivery_serviceable = FALSE
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS unserviceable_carts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN shipping_cost >= 299
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS high_shipping_cost_carts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN delivery_days >= 7
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS slow_delivery_carts
# MAGIC
# MAGIC FROM commerceiq.bronze.logistics_stream
# MAGIC
# MAGIC WHERE event_type = 'delivery_quote';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     w.warehouse_name,
# MAGIC     w.city,
# MAGIC     w.region,
# MAGIC
# MAGIC     COUNT(DISTINCT l.cart_id)
# MAGIC         AS total_carts,
# MAGIC
# MAGIC     ROUND(AVG(l.shipping_cost), 2)
# MAGIC         AS average_shipping_cost,
# MAGIC
# MAGIC     ROUND(AVG(l.delivery_days), 2)
# MAGIC         AS average_estimated_delivery_days,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN l.stock_available < l.quantity
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS insufficient_stock_carts
# MAGIC
# MAGIC FROM commerceiq.bronze.logistics_stream l
# MAGIC
# MAGIC JOIN commerceiq.source.warehouses w
# MAGIC     ON l.warehouse_id = w.warehouse_id
# MAGIC
# MAGIC WHERE l.event_type = 'delivery_quote'
# MAGIC
# MAGIC GROUP BY
# MAGIC     w.warehouse_name,
# MAGIC     w.city,
# MAGIC     w.region
# MAGIC
# MAGIC ORDER BY total_carts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC commerceiq.operations.order_logistics_preview AS
# MAGIC
# MAGIC WITH order_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         cart_id,
# MAGIC
# MAGIC         MAX(
# MAGIC             CASE
# MAGIC                 WHEN event_type = 'order_confirmed'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS purchased,
# MAGIC
# MAGIC         MAX(reason) AS recorded_reason
# MAGIC
# MAGIC     FROM commerceiq.bronze.orders_stream
# MAGIC
# MAGIC     GROUP BY cart_id
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC logistics_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         cart_id,
# MAGIC         warehouse_id,
# MAGIC         city,
# MAGIC         quantity,
# MAGIC         shipping_cost,
# MAGIC         delivery_days,
# MAGIC         stock_available,
# MAGIC         delivery_serviceable
# MAGIC
# MAGIC     FROM commerceiq.bronze.logistics_stream
# MAGIC
# MAGIC     WHERE event_type = 'delivery_quote'
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     l.*,
# MAGIC     o.purchased,
# MAGIC     o.recorded_reason
# MAGIC
# MAGIC FROM logistics_summary l
# MAGIC
# MAGIC JOIN order_summary o
# MAGIC     ON l.cart_id = o.cart_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.operations.order_logistics_preview
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN shipping_cost = 0
# MAGIC             THEN '1. Free Shipping'
# MAGIC
# MAGIC         WHEN shipping_cost <= 149
# MAGIC             THEN '2. Low Shipping Cost'
# MAGIC
# MAGIC         WHEN shipping_cost <= 299
# MAGIC             THEN '3. Medium Shipping Cost'
# MAGIC
# MAGIC         ELSE '4. High Shipping Cost'
# MAGIC
# MAGIC     END AS shipping_category,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(purchased) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS observed_conversion_rate
# MAGIC
# MAGIC FROM commerceiq.operations.order_logistics_preview
# MAGIC
# MAGIC GROUP BY 1
# MAGIC
# MAGIC ORDER BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN delivery_days <= 2
# MAGIC             THEN '1. Fast Delivery'
# MAGIC
# MAGIC         WHEN delivery_days <= 5
# MAGIC             THEN '2. Standard Delivery'
# MAGIC
# MAGIC         WHEN delivery_days <= 7
# MAGIC             THEN '3. Slow Delivery'
# MAGIC
# MAGIC         ELSE '4. Very Slow Delivery'
# MAGIC
# MAGIC     END AS delivery_category,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(purchased) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS observed_conversion_rate
# MAGIC
# MAGIC FROM commerceiq.operations.order_logistics_preview
# MAGIC
# MAGIC GROUP BY 1
# MAGIC
# MAGIC ORDER BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     recorded_reason,
# MAGIC
# MAGIC     COUNT(*) AS affected_carts
# MAGIC
# MAGIC FROM commerceiq.operations.order_logistics_preview
# MAGIC
# MAGIC WHERE purchased = 0
# MAGIC
# MAGIC AND recorded_reason IN (
# MAGIC     'High shipping cost',
# MAGIC     'Long delivery time',
# MAGIC     'Out of stock',
# MAGIC     'Delivery unavailable'
# MAGIC )
# MAGIC
# MAGIC GROUP BY recorded_reason
# MAGIC
# MAGIC ORDER BY affected_carts DESC;

# COMMAND ----------


# ==========================================
# PHASE 5 FINAL VALIDATION
# ==========================================

logistics = spark.table(
    LOGISTICS_TABLE
)

orders = spark.table(
    "commerceiq.bronze.orders_stream"
)

expected = (
    spark.table(SEED_TABLE)
    .filter(F.col("pipeline") == "logistics")
)

quotes = logistics.filter(
    F.col("event_type") == "delivery_quote"
)

shipments = logistics.filter(
    F.col("event_type") == "shipment_created"
)

purchases = orders.filter(
    F.col("event_type") == "order_confirmed"
)

summary = logistics.agg(
    F.count("*").alias("events"),
    F.countDistinct("event_id").alias("unique_events"),
    F.countDistinct("cart_id").alias("carts"),
    F.countDistinct("source_file").alias("files")
).first()


# CHECK 1: Genuine streaming pipeline

assert logistics_stream_df.isStreaming

print("PASS 1: Streaming DataFrame verified")


# CHECK 2: Correct number of carts and events

assert summary["carts"] == 100

assert summary["events"] == expected.count()

print("PASS 2: Cart and event counts verified")


# CHECK 3: No duplicate IDs

assert (
    summary["events"]
    == summary["unique_events"]
)

print("PASS 3: No duplicate event IDs")


# CHECK 4: Pipeline and input file isolation

assert summary["files"] == 2

assert logistics.filter(
    F.col("pipeline").isNull()
    | (F.col("pipeline") != "logistics")
).count() == 0

print("PASS 4: Logistics isolation verified")


# CHECK 5: One delivery quotation per cart

assert quotes.count() == 100

assert (
    quotes.select("cart_id")
    .distinct()
    .count()
    == 100
)

print("PASS 5: One quotation per cart")


# CHECK 6: Logistics data quality

invalid_quotes = quotes.filter(
    F.col("shipping_cost").isNull()
    | (F.col("shipping_cost") < 0)
    | F.col("delivery_days").isNull()
    | (F.col("delivery_days") <= 0)
    | F.col("stock_available").isNull()
    | (F.col("stock_available") < 0)
    | F.col("quantity").isNull()
    | (F.col("quantity") <= 0)
    | F.col("delivery_serviceable").isNull()
)

assert invalid_quotes.count() == 0

print("PASS 6: Valid logistics values")


# CHECK 7: Shipment and purchase consistency

shipment_keys = shipments.select(
    "cart_id", "order_id"
)

purchase_keys = purchases.select(
    "cart_id", "order_id"
)

assert (
    shipment_keys
    .exceptAll(purchase_keys)
    .count()
    == 0
)

assert (
    purchase_keys
    .exceptAll(shipment_keys)
    .count()
    == 0
)

print("PASS 7: Shipments match confirmed orders")


# CHECK 8: Order-logistics integration

integrated = spark.table(
    "commerceiq.operations.order_logistics_preview"
)

assert integrated.count() == 100

assert (
    integrated.select("cart_id")
    .distinct()
    .count()
    == 100
)

assert (
    integrated.filter(
        (F.col("purchased") == 1)
        & (
            (F.col("stock_available") < F.col("quantity"))
            | (F.col("delivery_serviceable") == False)
        )
    ).count()
    == 0
)

print("PASS 8: Cross-pipeline consistency")


# CHECK 9: Source event and metadata integrity

assert (
    expected.select("event_id")
    .exceptAll(logistics.select("event_id"))
    .count()
    == 0
)

assert (
    logistics.select("event_id")
    .exceptAll(expected.select("event_id"))
    .count()
    == 0
)

assert logistics.filter(
    F.col("event_time").isNull()
    | F.col("source_file").isNull()
    | F.col("ingested_at").isNull()
    | F.col("ingestion_method").isNull()
    | (F.col("ingestion_method") != "auto_loader")
).count() == 0

if "_rescued_data" in logistics.columns:

    assert logistics.filter(
        F.col("_rescued_data").isNotNull()
    ).count() == 0

print("PASS 9: Source and ingestion integrity")


# CHECK 10: Checkpoint and Delta storage

assert (
    logistics_wave2_actual
    - logistics_wave1_actual
    == logistics_wave2_expected
)

assert (
    logistics_before_restart
    == logistics_after_restart
)

assert not logistics_query_3.isActive

detail = spark.sql(
    f"DESCRIBE DETAIL {LOGISTICS_TABLE}"
).first()

assert detail["format"] == "delta"

print("PASS 10: Checkpoint and Delta verified")


# ==========================================
# FINAL REPORT
# ==========================================

print("\n" + "=" * 50)

print("COMMERCEIQ PHASE 5 COMPLETED")

print("Pipeline: Logistics")

print("Customer carts:", summary["carts"])

print("Total events:", summary["events"])

print("Delivery quotations:", quotes.count())

print("Shipments created:", shipments.count())

print("Integrated carts:", integrated.count())

print("Duplicate events: 0")

print("Validation: 10/10 PASSED")

print("=" * 50)


# COMMAND ----------

from pyspark.sql import functions as F

PRICING_INPUT = f"{LANDING}/stream/pricing"

PRICING_CHECKPOINT = f"{STATE}/checkpoints/pricing"

PRICING_SCHEMA_PATH = f"{STATE}/schemas/pricing"

PRICING_TABLE = "commerceiq.bronze.pricing_stream"

dbutils.fs.ls(PRICING_INPUT)

dbutils.fs.ls(PRICING_CHECKPOINT)

assert callable(publish_wave)
assert callable(build_stream)
assert callable(run_stream)

print("DYNAMIC PRICING CONFIGURATION READY")

print("Input:", PRICING_INPUT)
print("Checkpoint:", PRICING_CHECKPOINT)
print("Destination:", PRICING_TABLE)

# COMMAND ----------

# Publish the first pricing wave

pricing_wave1_expected = publish_wave(
    "pricing", 1
)

# Build the streaming DataFrame

pricing_stream_df = build_stream("pricing")

assert pricing_stream_df.isStreaming

print("Is Streaming:", pricing_stream_df.isStreaming)

# Execute Auto Loader

pricing_query_1 = run_stream("pricing")

# Verify the first source file independently

pricing_wave1_actual = (
    spark.table(PRICING_TABLE)
    .filter(
        F.col("source_file").endswith(
            "wave_01.json"
        )
    )
    .count()
)

assert pricing_wave1_actual == pricing_wave1_expected

assert pricing_wave1_actual == 50

print("\nFirst wave expected:", pricing_wave1_expected)

print("First wave ingested:", pricing_wave1_actual)

print("FIRST 50 PRICING EVENTS VERIFIED")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_id,
# MAGIC     cart_id,
# MAGIC     product_id,
# MAGIC     cart_price,
# MAGIC     checkout_price,
# MAGIC     price_change_pct,
# MAGIC     demand_score,
# MAGIC     pricing_reason,
# MAGIC     event_time,
# MAGIC     ingested_at
# MAGIC FROM commerceiq.bronze.pricing_stream
# MAGIC ORDER BY cart_id
# MAGIC LIMIT 20;

# COMMAND ----------

# Count existing records before publication

pricing_before_wave2 = spark.table(
    PRICING_TABLE
).count()

# Publish Wave 2 safely

pricing_wave2_expected = publish_wave(
    "pricing", 2
)

# Resume the same streaming query

pricing_query_2 = run_stream("pricing")

pricing_df = spark.table(PRICING_TABLE)

# Calculate counts from persistent data

pricing_wave1_actual = pricing_df.filter(
    F.col("source_file").endswith("wave_01.json")
).count()

pricing_wave2_actual = pricing_df.filter(
    F.col("source_file").endswith("wave_02.json")
).count()

pricing_total = pricing_df.count()

pricing_new_events = (
    pricing_total - pricing_before_wave2
)

# Validate both waves

assert pricing_wave1_actual == 50

assert pricing_wave2_actual == pricing_wave2_expected

assert pricing_wave2_actual == 50

assert pricing_total == 100

assert pricing_new_events in [0, 50]

print("Wave 1 events:", pricing_wave1_actual)

print("Wave 2 events:", pricing_wave2_actual)

print("New events in this execution:", pricing_new_events)

print("Total pricing events:", pricing_total)

if pricing_new_events == 50:

    print("INCREMENTAL PRICING INGESTION VERIFIED")

else:

    print("BOTH WAVES ALREADY INGESTED SAFELY")

# COMMAND ----------

pricing_before_restart = spark.table(
    PRICING_TABLE
).count()

pricing_query_3 = run_stream("pricing")

pricing_after_restart = spark.table(
    PRICING_TABLE
).count()

assert pricing_before_restart == pricing_after_restart

assert pricing_after_restart == 100

print("Before restart:", pricing_before_restart)

print("After restart:", pricing_after_restart)

print(
    "Duplicate events added:",
    pricing_after_restart - pricing_before_restart
)

print("PRICING CHECKPOINT TEST PASSED")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     pricing_reason,
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     ROUND(AVG(cart_price), 2)
# MAGIC         AS average_original_price,
# MAGIC
# MAGIC     ROUND(AVG(checkout_price), 2)
# MAGIC         AS average_checkout_price,
# MAGIC
# MAGIC     ROUND(AVG(price_change_pct), 2)
# MAGIC         AS average_price_change
# MAGIC
# MAGIC FROM commerceiq.bronze.pricing_stream
# MAGIC
# MAGIC GROUP BY pricing_reason
# MAGIC
# MAGIC ORDER BY total_carts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN demand_score >= 85 THEN 'High Demand'
# MAGIC         WHEN demand_score >= 65 THEN 'Moderate Demand'
# MAGIC         ELSE 'Low Demand'
# MAGIC     END AS demand_category,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     ROUND(AVG(price_change_pct), 2)
# MAGIC         AS average_price_change,
# MAGIC
# MAGIC     MAX(price_change_pct)
# MAGIC         AS maximum_price_increase,
# MAGIC
# MAGIC     MIN(price_change_pct)
# MAGIC         AS minimum_price_change
# MAGIC
# MAGIC FROM commerceiq.bronze.pricing_stream
# MAGIC
# MAGIC GROUP BY 1
# MAGIC
# MAGIC ORDER BY average_price_change DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC     s.cart_id,
# MAGIC     s.event_time,
# MAGIC     s.demand_score,
# MAGIC     s.cart_price,
# MAGIC     s.checkout_price,
# MAGIC     s.price_change_pct,
# MAGIC     s.pricing_reason
# MAGIC
# MAGIC FROM commerceiq.bronze.pricing_stream s
# MAGIC
# MAGIC JOIN commerceiq.source.products p
# MAGIC     ON s.product_id = p.product_id
# MAGIC
# MAGIC ORDER BY
# MAGIC     p.product_name,
# MAGIC     s.event_time;

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC commerceiq.operations.customer_journey_preview AS
# MAGIC
# MAGIC WITH order_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         cart_id,
# MAGIC
# MAGIC         MAX(customer_id) AS customer_id,
# MAGIC
# MAGIC         MAX(product_id) AS product_id,
# MAGIC
# MAGIC         MAX(channel) AS channel,
# MAGIC
# MAGIC         MIN(
# MAGIC             CASE
# MAGIC                 WHEN event_type = 'cart_added'
# MAGIC                 THEN event_time
# MAGIC             END
# MAGIC         ) AS cart_created_at,
# MAGIC
# MAGIC         MAX(
# MAGIC             CASE
# MAGIC                 WHEN event_type = 'checkout_started'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS checkout_started,
# MAGIC
# MAGIC         MAX(
# MAGIC             CASE
# MAGIC                 WHEN event_type = 'payment_attempted'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS payment_attempted,
# MAGIC
# MAGIC         MAX(
# MAGIC             CASE
# MAGIC                 WHEN event_type = 'payment_success'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS payment_success,
# MAGIC
# MAGIC         MAX(
# MAGIC             CASE
# MAGIC                 WHEN event_type = 'order_confirmed'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS purchased,
# MAGIC
# MAGIC         MAX(reason) AS recorded_reason,
# MAGIC
# MAGIC         SUM(COALESCE(order_value, 0))
# MAGIC             AS revenue
# MAGIC
# MAGIC     FROM commerceiq.bronze.orders_stream
# MAGIC
# MAGIC     GROUP BY cart_id
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC logistics_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         cart_id,
# MAGIC         warehouse_id,
# MAGIC         city,
# MAGIC         quantity,
# MAGIC         shipping_cost,
# MAGIC         delivery_days,
# MAGIC         stock_available,
# MAGIC         delivery_serviceable
# MAGIC
# MAGIC     FROM commerceiq.bronze.logistics_stream
# MAGIC
# MAGIC     WHERE event_type = 'delivery_quote'
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC pricing_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         cart_id,
# MAGIC         cart_price,
# MAGIC         checkout_price,
# MAGIC         price_change_pct,
# MAGIC         demand_score,
# MAGIC         pricing_reason
# MAGIC
# MAGIC     FROM commerceiq.bronze.pricing_stream
# MAGIC
# MAGIC     WHERE event_type = 'price_updated'
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     o.*,
# MAGIC
# MAGIC     l.warehouse_id,
# MAGIC     l.city,
# MAGIC     l.quantity,
# MAGIC     l.shipping_cost,
# MAGIC     l.delivery_days,
# MAGIC     l.stock_available,
# MAGIC     l.delivery_serviceable,
# MAGIC
# MAGIC     p.cart_price,
# MAGIC     p.checkout_price,
# MAGIC     p.price_change_pct,
# MAGIC     p.demand_score,
# MAGIC     p.pricing_reason,
# MAGIC
# MAGIC     p.checkout_price * l.quantity
# MAGIC         + l.shipping_cost AS checkout_total
# MAGIC
# MAGIC FROM order_summary o
# MAGIC
# MAGIC JOIN logistics_summary l
# MAGIC     ON o.cart_id = l.cart_id
# MAGIC
# MAGIC JOIN pricing_summary p
# MAGIC     ON o.cart_id = p.cart_id;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     cart_id,
# MAGIC     city,
# MAGIC     cart_price,
# MAGIC     checkout_price,
# MAGIC     price_change_pct,
# MAGIC     shipping_cost,
# MAGIC     delivery_days,
# MAGIC     checkout_total,
# MAGIC     purchased,
# MAGIC     recorded_reason
# MAGIC
# MAGIC FROM commerceiq.operations.customer_journey_preview
# MAGIC
# MAGIC ORDER BY cart_id
# MAGIC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN price_change_pct < 0
# MAGIC             THEN '1. Discount'
# MAGIC
# MAGIC         WHEN price_change_pct = 0
# MAGIC             THEN '2. No Change'
# MAGIC
# MAGIC         WHEN price_change_pct <= 10
# MAGIC             THEN '3. Moderate Increase'
# MAGIC
# MAGIC         ELSE '4. High Increase'
# MAGIC
# MAGIC     END AS price_category,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(purchased) AS purchases,
# MAGIC
# MAGIC     COUNT(*) - SUM(purchased)
# MAGIC         AS not_yet_purchased,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS observed_conversion_rate
# MAGIC
# MAGIC FROM commerceiq.operations.customer_journey_preview
# MAGIC
# MAGIC GROUP BY 1
# MAGIC
# MAGIC ORDER BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN price_change_pct >= 20
# MAGIC             THEN 'High Price Increase'
# MAGIC         ELSE 'Normal Pricing'
# MAGIC     END AS pricing_condition,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN shipping_cost >= 299
# MAGIC             THEN 'High Shipping'
# MAGIC         ELSE 'Normal Shipping'
# MAGIC     END AS shipping_condition,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(purchased) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS observed_conversion_rate
# MAGIC
# MAGIC FROM commerceiq.operations.customer_journey_preview
# MAGIC
# MAGIC GROUP BY 1, 2
# MAGIC
# MAGIC ORDER BY observed_conversion_rate DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COALESCE(
# MAGIC         recorded_reason,
# MAGIC         'Unknown / Pending'
# MAGIC     ) AS dropoff_reason,
# MAGIC
# MAGIC     COUNT(*) AS affected_carts
# MAGIC
# MAGIC FROM commerceiq.operations.customer_journey_preview
# MAGIC
# MAGIC WHERE purchased = 0
# MAGIC
# MAGIC GROUP BY 1
# MAGIC
# MAGIC ORDER BY affected_carts DESC;

# COMMAND ----------


# ==========================================
# PHASE 6 FINAL VALIDATION
# ==========================================

pricing = spark.table(PRICING_TABLE)

orders = spark.table(
    "commerceiq.bronze.orders_stream"
)

logistics = spark.table(
    "commerceiq.bronze.logistics_stream"
)

integrated = spark.table(
    "commerceiq.operations.customer_journey_preview"
)

expected = (
    spark.table(SEED_TABLE)
    .filter(F.col("pipeline") == "pricing")
)

summary = pricing.agg(
    F.count("*").alias("events"),
    F.countDistinct("event_id").alias("unique_events"),
    F.countDistinct("cart_id").alias("carts"),
    F.countDistinct("source_file").alias("files")
).first()


# CHECK 1: Streaming pipeline verified

assert pricing_stream_df.isStreaming

print("PASS 1: Streaming DataFrame verified")


# CHECK 2: Pricing record counts

assert summary["events"] == 100

assert summary["carts"] == 100

assert summary["events"] == expected.count()

print("PASS 2: All 100 pricing events verified")


# CHECK 3: No duplicates

assert summary["events"] == summary["unique_events"]

print("PASS 3: No duplicate pricing events")


# CHECK 4: Pipeline and file isolation

assert summary["files"] == 2

assert pricing.filter(
    F.col("pipeline").isNull()
    | (F.col("pipeline") != "pricing")
    | F.col("event_type").isNull()
    | (F.col("event_type") != "price_updated")
).count() == 0

print("PASS 4: Pricing pipeline isolation verified")


# CHECK 5: Pricing data quality

invalid_prices = pricing.filter(
    F.col("cart_price").isNull()
    | (F.col("cart_price") <= 0)
    | F.col("checkout_price").isNull()
    | (F.col("checkout_price") <= 0)
    | F.col("price_change_pct").isNull()
    | (~F.col("price_change_pct").between(-15, 30))
    | F.col("demand_score").isNull()
    | (~F.col("demand_score").between(1, 100))
    | F.col("pricing_reason").isNull()
)

assert invalid_prices.count() == 0

print("PASS 5: Valid pricing and demand values")


# CHECK 6: Price calculation consistency

incorrect_prices = pricing.filter(
    F.col("checkout_price") !=
    F.round(
        F.col("cart_price")
        * (100 + F.col("price_change_pct"))
        / 100
    )
)

assert incorrect_prices.count() == 0

print("PASS 6: Dynamic price calculations verified")


# CHECK 7: Exact source event matching

assert (
    expected.select("event_id")
    .exceptAll(pricing.select("event_id"))
    .count() == 0
)

assert (
    pricing.select("event_id")
    .exceptAll(expected.select("event_id"))
    .count() == 0
)

assert pricing.filter(
    F.col("event_time").isNull()
    | F.col("ingested_at").isNull()
    | F.col("source_file").isNull()
    | F.col("ingestion_method").isNull()
    | (F.col("ingestion_method") != "auto_loader")
).count() == 0

if "_rescued_data" in pricing.columns:

    assert pricing.filter(
        F.col("_rescued_data").isNotNull()
    ).count() == 0

print("PASS 7: Source IDs and metadata verified")


# CHECK 8: Three-pipeline integration

assert integrated.count() == 100

assert (
    integrated.select("cart_id")
    .distinct()
    .count() == 100
)

assert (
    orders.select("cart_id").distinct()
    .exceptAll(integrated.select("cart_id"))
    .count() == 0
)

assert (
    logistics.select("cart_id").distinct()
    .exceptAll(integrated.select("cart_id"))
    .count() == 0
)

print("PASS 8: All three pipelines integrated")


# CHECK 9: Purchase revenue consistency

incorrect_revenue = integrated.filter(
    (F.col("purchased") == 1)
    & (
        F.col("checkout_total").isNull()
        | F.col("revenue").isNull()
        | (
            F.col("revenue")
            != F.col("checkout_total")
        )
    )
)

assert incorrect_revenue.count() == 0

assert integrated.filter(
    (F.col("purchased") == 0)
    & (F.col("revenue") != 0)
).count() == 0

print("PASS 9: Cross-pipeline revenue consistency")


# CHECK 10: Checkpoint and Delta format

assert pricing_wave1_actual == 50

assert pricing_wave2_actual == 50

assert pricing_before_restart == pricing_after_restart

assert not pricing_query_3.isActive

detail = spark.sql(
    f"DESCRIBE DETAIL {PRICING_TABLE}"
).first()

assert detail["format"] == "delta"

print("PASS 10: Checkpoint and Delta Lake verified")


# ==========================================
# FINAL REPORT
# ==========================================

business_summary = integrated.agg(
    F.count("*").alias("total_carts"),
    F.sum("purchased").alias("purchases"),
    F.sum("revenue").alias("total_revenue")
).first()

print("\n" + "=" * 50)

print("COMMERCEIQ PHASE 6 COMPLETED")

print("Order events:", orders.count())

print("Logistics events:", logistics.count())

print("Pricing events:", pricing.count())

print(
    "Total streaming events:",
    orders.count()
    + logistics.count()
    + pricing.count()
)

print("Integrated carts:", business_summary["total_carts"])

print("Successful purchases:", business_summary["purchases"])

print("Simulated revenue:", business_summary["total_revenue"])

print("Duplicate pricing events: 0")

print("Streaming pipelines: 3/3 COMPLETED")

print("Validation: 10/10 PASSED")

print("=" * 50)


# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "commerceiq"

BATCH_PATH = (
    "/Volumes/commerceiq/source/landing/"
    "batch/historical_events"
)

HISTORICAL_TABLE = (
    "commerceiq.source.historical_events"
)

PIPELINES = [
    "orders",
    "logistics",
    "pricing"
]

BATCH_TABLES = {
    pipeline: f"commerceiq.bronze.{pipeline}_batch"
    for pipeline in PIPELINES
}

STREAM_TABLES = {
    pipeline: f"commerceiq.bronze.{pipeline}_stream"
    for pipeline in PIPELINES
}

historical_source = spark.table(
    HISTORICAL_TABLE
)

EVENT_SCHEMA = historical_source.schema

EVENT_COLUMNS = EVENT_SCHEMA.fieldNames()

print("BATCH CONFIGURATION READY")

print("Source:", BATCH_PATH)

print("Schema columns:", len(EVENT_COLUMNS))

display(dbutils.fs.ls(BATCH_PATH))

# COMMAND ----------


# ==========================================
# HISTORICAL BATCH READER
# ==========================================

batch_raw_df = (
    spark.read

    .format("csv")

    .option("header", "true")

    .option("mode", "FAILFAST")

    .option("enforceSchema", "false")

    .option("pathGlobFilter", "*.csv")

    .schema(EVENT_SCHEMA)

    .load(BATCH_PATH)

    .select(
        "*",
        F.col("_metadata.file_path")
        .alias("source_file")
    )
)

assert not batch_raw_df.isStreaming

print("HISTORICAL CSV LOADED")

print("Is Streaming:", batch_raw_df.isStreaming)

batch_raw_df.printSchema()

display(batch_raw_df.limit(10))


# COMMAND ----------


raw_summary = batch_raw_df.agg(

    F.count("*").alias("events"),

    F.countDistinct("event_id")
    .alias("unique_events"),

    F.countDistinct("cart_id")
    .alias("carts"),

    F.countDistinct("pipeline")
    .alias("pipelines")

).first()

assert raw_summary["carts"] == 2000

assert (
    raw_summary["events"]
    == raw_summary["unique_events"]
)

assert raw_summary["pipelines"] == 3

# Compare the complete event payloads.

csv_events = batch_raw_df.select(
    *EVENT_COLUMNS
)

source_events = historical_source.select(
    *EVENT_COLUMNS
)

assert (
    csv_events
    .exceptAll(source_events)
    .limit(1)
    .count()
    == 0
)

assert (
    source_events
    .exceptAll(csv_events)
    .limit(1)
    .count()
    == 0
)

print("HISTORICAL SOURCE INTEGRITY VERIFIED")

print("Total events:", raw_summary["events"])

print("Unique events:", raw_summary["unique_events"])

print("Unique carts:", raw_summary["carts"])

print("Business pipelines:", raw_summary["pipelines"])


# COMMAND ----------

batch_bronze_df = (
    batch_raw_df

    .withColumn(
        "ingested_at",
        F.current_timestamp()
    )

    .withColumn(
        "ingestion_date",
        F.current_date()
    )

    .withColumn(
        "ingestion_method",
        F.lit("spark_batch")
    )

    .withColumn(
        "_rescued_data",
        F.lit(None).cast("string")
    )
)

print("BRONZE INGESTION METADATA ADDED")

display(
    batch_bronze_df.select(
        "event_id",
        "cart_id",
        "pipeline",
        "event_type",
        "event_time",
        "ingested_at",
        "ingestion_date",
        "ingestion_method",
        "source_file"
    ).limit(10)
)

# COMMAND ----------


# ==========================================
# PRESERVE EXISTING STREAMING TABLES
# ==========================================

def latest_delta_version(table_name):

    return spark.sql(
        f"DESCRIBE HISTORY {table_name} LIMIT 1"
    ).first()["version"]


stream_versions_before = {
    pipeline: latest_delta_version(table)
    for pipeline, table in STREAM_TABLES.items()
}


# ==========================================
# CREATE HISTORICAL BRONZE TABLES
# ==========================================

def ingest_historical_batch():

    for pipeline in PIPELINES:

        pipeline_df = batch_bronze_df.filter(
            F.col("pipeline") == pipeline
        )

        temp_view = (
            f"commerceiq_phase7_{pipeline}"
        )

        target_table = BATCH_TABLES[pipeline]

        pipeline_df.createOrReplaceTempView(
            temp_view
        )

        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS
            {target_table}

            USING DELTA

            AS SELECT *
            FROM {temp_view}
        """)

        print(f"READY: {target_table}")


ingest_historical_batch()

print("\nALL THREE BRONZE BATCH TABLES READY")


# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN commerceiq.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_type,
# MAGIC     COUNT(*) AS total_events,
# MAGIC     COUNT(DISTINCT cart_id) AS unique_carts
# MAGIC FROM commerceiq.bronze.orders_batch
# MAGIC GROUP BY event_type
# MAGIC ORDER BY total_events DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS delivery_quotes,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(shipping_cost), 2
# MAGIC     ) AS average_shipping_cost,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(delivery_days), 2
# MAGIC     ) AS average_delivery_days,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN stock_available < quantity
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS insufficient_stock_carts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN delivery_serviceable = FALSE
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS unavailable_delivery_carts
# MAGIC
# MAGIC FROM commerceiq.bronze.logistics_batch
# MAGIC
# MAGIC WHERE event_type = 'delivery_quote';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     pricing_reason,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     ROUND(AVG(cart_price), 2)
# MAGIC         AS average_original_price,
# MAGIC
# MAGIC     ROUND(AVG(checkout_price), 2)
# MAGIC         AS average_checkout_price,
# MAGIC
# MAGIC     ROUND(AVG(price_change_pct), 2)
# MAGIC         AS average_price_change
# MAGIC
# MAGIC FROM commerceiq.bronze.pricing_batch
# MAGIC
# MAGIC GROUP BY pricing_reason
# MAGIC
# MAGIC ORDER BY total_carts DESC;

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Orders' AS pipeline,
# MAGIC     'Batch' AS processing_mode,
# MAGIC     COUNT(*) AS total_events,
# MAGIC     COUNT(DISTINCT cart_id) AS unique_carts
# MAGIC FROM commerceiq.bronze.orders_batch
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Orders',
# MAGIC     'Streaming',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.bronze.orders_stream
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Logistics',
# MAGIC     'Batch',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.bronze.logistics_batch
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Logistics',
# MAGIC     'Streaming',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.bronze.logistics_stream
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Pricing',
# MAGIC     'Batch',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.bronze.pricing_batch
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Pricing',
# MAGIC     'Streaming',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.bronze.pricing_stream
# MAGIC
# MAGIC ORDER BY pipeline, processing_mode;
# MAGIC

# COMMAND ----------

batch_versions_before = {
    pipeline: latest_delta_version(table)
    for pipeline, table in BATCH_TABLES.items()
}

# Execute the same batch ingestion again.

ingest_historical_batch()

batch_versions_after = {
    pipeline: latest_delta_version(table)
    for pipeline, table in BATCH_TABLES.items()
}

assert (
    batch_versions_before
    == batch_versions_after
)

print("\nBEFORE RERUN:", batch_versions_before)

print("AFTER RERUN:", batch_versions_after)

print("New Delta write transactions: 0")

print("BATCH RERUN SAFETY TEST PASSED")

# COMMAND ----------


# ==========================================
# PHASE 7 FINAL VALIDATION
# ==========================================

orders_batch = spark.table(
    BATCH_TABLES["orders"]
)

logistics_batch = spark.table(
    BATCH_TABLES["logistics"]
)

pricing_batch = spark.table(
    BATCH_TABLES["pricing"]
)

combined_batch = (
    orders_batch
    .unionByName(logistics_batch)
    .unionByName(pricing_batch)
)

batch_summary = combined_batch.agg(
    F.count("*").alias("events"),
    F.countDistinct("event_id").alias("unique_events"),
    F.countDistinct("cart_id").alias("carts"),
    F.countDistinct("pipeline").alias("pipelines")
).first()


# CHECK 1: Batch DataFrame

assert not batch_raw_df.isStreaming

print("PASS 1: Batch DataFrame verified")


# CHECK 2: All historical carts ingested

assert batch_summary["carts"] == 2000

assert batch_summary["pipelines"] == 3

print("PASS 2: All 2000 historical carts verified")


# CHECK 3: Source and destination event counts

assert (
    batch_summary["events"]
    == historical_source.count()
)

print("PASS 3: Source and target event counts match")


# CHECK 4: No duplicate event IDs

assert (
    batch_summary["events"]
    == batch_summary["unique_events"]
)

print("PASS 4: No duplicate historical events")


# CHECK 5: Pipeline isolation

for pipeline, table in BATCH_TABLES.items():

    df = spark.table(table)

    assert df.filter(
        F.col("pipeline").isNull()
        | (F.col("pipeline") != pipeline)
    ).count() == 0

    assert (
        df.select("cart_id")
        .distinct()
        .count()
        == 2000
    )

print("PASS 5: All three batch pipelines isolated")


# CHECK 6: Expected business event counts

cart_added = orders_batch.filter(
    F.col("event_type") == "cart_added"
)

quotes = logistics_batch.filter(
    F.col("event_type") == "delivery_quote"
)

assert cart_added.count() == 2000

assert quotes.count() == 2000

assert pricing_batch.count() == 2000

assert (
    cart_added.select("cart_id")
    .distinct().count() == 2000
)

assert (
    quotes.select("cart_id")
    .distinct().count() == 2000
)

assert pricing_batch.filter(
    F.col("event_type").isNull()
    | (F.col("event_type") != "price_updated")
).count() == 0

print("PASS 6: Business event counts verified")


# CHECK 7: Ingestion metadata

invalid_metadata = combined_batch.filter(

    F.col("event_id").isNull()

    | F.col("event_time").isNull()

    | F.col("source_file").isNull()

    | F.col("ingested_at").isNull()

    | F.col("ingestion_date").isNull()

    | F.col("ingestion_method").isNull()

    | (F.col("ingestion_method") != "spark_batch")

    | F.col("source_mode").isNull()

    | (F.col("source_mode") != "batch")

    | F.col("_rescued_data").isNotNull()
)

assert invalid_metadata.count() == 0

print("PASS 7: Batch metadata verified")


# CHECK 8: Complete source payload integrity

target_payload = combined_batch.select(
    *EVENT_COLUMNS
)

source_payload = historical_source.select(
    *EVENT_COLUMNS
)

assert (
    target_payload
    .exceptAll(source_payload)
    .limit(1)
    .count()
    == 0
)

assert (
    source_payload
    .exceptAll(target_payload)
    .limit(1)
    .count()
    == 0
)

print("PASS 8: Complete event payloads match")


# CHECK 9: Delta storage and streaming preservation

for table in BATCH_TABLES.values():

    detail = spark.sql(
        f"DESCRIBE DETAIL {table}"
    ).first()

    assert detail["format"] == "delta"

stream_versions_after = {
    pipeline: latest_delta_version(table)
    for pipeline, table in STREAM_TABLES.items()
}

assert (
    stream_versions_before
    == stream_versions_after
)

print("PASS 9: Delta format and streaming preservation")


# CHECK 10: Rerun safety and cohort isolation

assert (
    batch_versions_before
    == batch_versions_after
)

combined_stream = (
    spark.table(STREAM_TABLES["orders"])
    .select("event_id", "cart_id")

    .unionByName(
        spark.table(STREAM_TABLES["logistics"])
        .select("event_id", "cart_id")
    )

    .unionByName(
        spark.table(STREAM_TABLES["pricing"])
        .select("event_id", "cart_id")
    )
)

batch_cart_ids = combined_batch.select(
    "cart_id"
).distinct()

stream_cart_ids = combined_stream.select(
    "cart_id"
).distinct()

assert stream_cart_ids.count() == 100

assert (
    batch_cart_ids
    .intersect(stream_cart_ids)
    .count()
    == 0
)

assert (
    batch_cart_ids
    .unionByName(stream_cart_ids)
    .distinct()
    .count()
    == 2100
)

assert (
    combined_batch.select("event_id")
    .intersect(
        combined_stream.select("event_id")
    )
    .count()
    == 0
)

print("PASS 10: Rerun safety and cohort isolation")


# ==========================================
# FINAL REPORT
# ==========================================

print("\n" + "=" * 50)

print("COMMERCEIQ PHASE 7 COMPLETED")

print("Historical carts:", batch_summary["carts"])

print("Historical events:", batch_summary["events"])

print("Historical order events:", orders_batch.count())

print("Historical logistics events:", logistics_batch.count())

print("Historical pricing events:", pricing_batch.count())

print("Streaming carts: 100")

print("Total distinct carts: 2100")

print("Bronze batch tables: 3")

print("Bronze streaming tables: 3")

print("Duplicate historical events: 0")

print("Validation: 10/10 PASSED")

print("=" * 50)


# COMMAND ----------

from functools import reduce

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "commerceiq"

PIPELINES = [
    "orders",
    "logistics",
    "pricing"
]

MODES = [
    "batch",
    "stream"
]

BRONZE_TABLES = {
    (pipeline, mode):
        f"commerceiq.bronze.{pipeline}_{mode}"
    for pipeline in PIPELINES
    for mode in MODES
}

SILVER_TABLES = {
    pipeline:
        f"commerceiq.silver.{pipeline}"
    for pipeline in PIPELINES
}

AUDIT_TABLE = (
    "commerceiq.operations.phase8_classified"
)

QUARANTINE_TABLE = (
    "commerceiq.operations.rejected_events"
)

EVENT_COLUMNS = spark.table(
    "commerceiq.source.historical_events"
).schema.fieldNames()

METADATA_COLUMNS = [
    "source_file",
    "ingested_at",
    "ingestion_date",
    "ingestion_method",
    "_rescued_data"
]

OUTPUT_COLUMNS = (
    EVENT_COLUMNS
    + METADATA_COLUMNS
    + ["etl_processed_at"]
)


def latest_version(table_name):

    return spark.sql(
        f"DESCRIBE HISTORY {table_name} LIMIT 1"
    ).first()["version"]


bronze_versions_before = {
    table: latest_version(table)
    for table in BRONZE_TABLES.values()
}

print("ETL CONFIGURATION READY")
print("Bronze source tables:", len(BRONZE_TABLES))
print("Original event columns:", len(EVENT_COLUMNS))

# COMMAND ----------


# ==========================================
# EXTRACT: READ ALL BRONZE TABLES
# ==========================================

bronze_frames = []

for (pipeline, mode), table in BRONZE_TABLES.items():

    df = spark.table(table)

    # Ensure compatibility with streaming schemas.

    if "_rescued_data" not in df.columns:

        df = df.withColumn(
            "_rescued_data",
            F.lit(None).cast("string")
        )

    aligned = (
        df.select(
            *EVENT_COLUMNS,
            *METADATA_COLUMNS
        )
        .withColumn(
            "_expected_pipeline",
            F.lit(pipeline)
        )
        .withColumn(
            "_expected_mode",
            F.lit(mode)
        )
    )

    bronze_frames.append(aligned)

    print("EXTRACTED:", table)


bronze_combined = reduce(
    lambda left, right: left.unionByName(right),
    bronze_frames
)

bronze_summary = bronze_combined.agg(
    F.count("*").alias("events"),
    F.countDistinct("event_id").alias("unique_events"),
    F.countDistinct("cart_id").alias("unique_carts")
).first()

assert bronze_summary["unique_carts"] == 2100

print("\nEXTRACTION COMPLETED")

print("Total events:", bronze_summary["events"])

print("Unique events:", bronze_summary["unique_events"])

print("Unique carts:", bronze_summary["unique_carts"])

display(
    bronze_combined
    .groupBy("pipeline", "source_mode")
    .count()
    .orderBy("pipeline", "source_mode")
)


# COMMAND ----------


# ==========================================
# TRANSFORM: DATA QUALITY RULES
# ==========================================

def nonblank(column_name):

    return (
        F.col(column_name).isNotNull()
        & (F.length(F.trim(F.col(column_name))) > 0)
    )


def positive(column_name):

    return (
        F.col(column_name).isNotNull()
        & (F.col(column_name) > 0)
    )


def nonnegative(column_name):

    return (
        F.col(column_name).isNotNull()
        & (F.col(column_name) >= 0)
    )


def validate_events(df):

    # ======================================
    # REFERENTIAL INTEGRITY
    # ======================================

    customers = (
        spark.table("commerceiq.source.customers")
        .select("customer_id")
        .distinct()
        .withColumn("_customer_exists", F.lit(True))
    )

    products = (
        spark.table("commerceiq.source.products")
        .select("product_id")
        .distinct()
        .withColumn("_product_exists", F.lit(True))
    )

    warehouses = (
        spark.table("commerceiq.source.warehouses")
        .select("warehouse_id")
        .distinct()
        .withColumn("_warehouse_exists", F.lit(True))
    )

    checked = (
        df.join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .join(warehouses, "warehouse_id", "left")
    )

    rules = []

    def require(condition, reason):

        rules.append(
            F.when(
                ~F.coalesce(condition, F.lit(False)),
                F.lit(reason)
            )
        )

    # ======================================
    # COMMON VALIDATION
    # ======================================

    for column in [
        "event_id",
        "cart_id",
        "customer_id",
        "product_id",
        "warehouse_id",
        "pipeline",
        "event_type",
        "source_mode",
        "city",
        "channel",
        "currency"
    ]:

        require(
            nonblank(column),
            f"MISSING_{column.upper()}"
        )

    require(
        F.col("event_time").isNotNull(),
        "MISSING_EVENT_TIME"
    )

    require(
        positive("event_seq"),
        "INVALID_EVENT_SEQUENCE"
    )

    require(
        positive("quantity"),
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

    require(
        F.col("_customer_exists") == True,
        "UNKNOWN_CUSTOMER"
    )

    require(
        F.col("_product_exists") == True,
        "UNKNOWN_PRODUCT"
    )

    require(
        F.col("_warehouse_exists") == True,
        "UNKNOWN_WAREHOUSE"
    )

    require(
        F.col("_rescued_data").isNull(),
        "RESCUED_DATA_PRESENT"
    )

    require(
        nonblank("source_file"),
        "MISSING_SOURCE_FILE"
    )

    require(
        F.col("ingested_at").isNotNull(),
        "MISSING_INGESTION_TIMESTAMP"
    )

    require(
        F.col("ingestion_date").isNotNull(),
        "MISSING_INGESTION_DATE"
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

    # ======================================
    # EVENT TYPE VALIDATION
    # ======================================

    valid_order_events = [
        "cart_added",
        "checkout_started",
        "payment_attempted",
        "payment_failed",
        "payment_success",
        "order_confirmed",
        "cart_exit"
    ]

    valid_event_type = (
        (
            (F.col("pipeline") == "orders")
            & F.col("event_type").isin(valid_order_events)
        )
        |
        (
            (F.col("pipeline") == "logistics")
            & F.col("event_type").isin(
                "delivery_quote",
                "shipment_created"
            )
        )
        |
        (
            (F.col("pipeline") == "pricing")
            & (F.col("event_type") == "price_updated")
        )
    )

    require(
        valid_event_type,
        "INVALID_EVENT_TYPE"
    )

    # ======================================
    # CONDITIONAL BUSINESS RULES
    # ======================================

    def require_for_event(event_type, condition, reason):

        require(
            F.when(
                F.col("event_type") == event_type,
                F.coalesce(condition, F.lit(False))
            ).otherwise(F.lit(True)),
            reason
        )

    # ORDER VALIDATION

    require_for_event(
        "cart_added",
        positive("cart_price"),
        "INVALID_CART_PRICE"
    )

    require_for_event(
        "checkout_started",
        positive("checkout_price"),
        "INVALID_CHECKOUT_PRICE"
    )

    for event_type in [
        "payment_attempted",
        "payment_success",
        "payment_failed",
        "order_confirmed"
    ]:

        require_for_event(
            event_type,
            F.col("payment_method").isin(
                "UPI",
                "Credit Card",
                "Debit Card",
                "Net Banking"
            ),
            "INVALID_PAYMENT_METHOD"
        )

    require_for_event(
        "order_confirmed",
        nonblank("order_id")
        & positive("order_value"),
        "INVALID_CONFIRMED_ORDER"
    )

    require_for_event(
        "cart_exit",
        nonblank("reason"),
        "MISSING_EXIT_REASON"
    )

    require_for_event(
        "payment_failed",
        nonblank("reason"),
        "MISSING_PAYMENT_FAILURE_REASON"
    )

    # LOGISTICS VALIDATION

    require_for_event(
        "delivery_quote",
        nonnegative("shipping_cost")
        & positive("delivery_days")
        & nonnegative("stock_available")
        & F.col("delivery_serviceable").isNotNull(),
        "INVALID_LOGISTICS_QUOTE"
    )

    require_for_event(
        "shipment_created",
        nonblank("order_id"),
        "MISSING_SHIPMENT_ORDER_ID"
    )

    # PRICING VALIDATION

    require_for_event(
        "price_updated",
        positive("cart_price")
        & positive("checkout_price")
        & F.col("price_change_pct").between(-15, 30)
        & F.col("demand_score").between(1, 100)
        & nonblank("pricing_reason"),
        "INVALID_PRICING_DATA"
    )

    expected_price = F.bround(
        F.col("cart_price")
        * (100 + F.col("price_change_pct"))
        / 100,
        0
    )

    require_for_event(
        "price_updated",
        F.col("checkout_price") == expected_price,
        "PRICE_CALCULATION_MISMATCH"
    )

    # ======================================
    # DATA QUALITY CLASSIFICATION
    # ======================================

    return (
        checked
        .withColumn(
            "dq_reason",
            F.concat_ws("; ", *rules)
        )
        .drop(
            "_customer_exists",
            "_product_exists",
            "_warehouse_exists"
        )
    )


print("DATA QUALITY VALIDATION ENGINE READY")


# COMMAND ----------


# ==========================================
# DEDUPLICATION AND CONFLICT DETECTION
# ==========================================

def classify_events(df):

    validated = validate_events(df)

    invalid = validated.filter(
        F.col("dq_reason") != ""
    )

    valid = (
        validated
        .filter(F.col("dq_reason") == "")
        .withColumn(
            "_payload_hash",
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

    # Detect different valid payloads sharing an event ID.

    variants = (
        valid.groupBy("event_id")
        .agg(
            F.countDistinct("_payload_hash")
            .alias("_payload_variants")
        )
    )

    # Keep the latest ingested copy of an identical event.

    duplicate_window = (
        Window.partitionBy("event_id")
        .orderBy(
            F.col("ingested_at").desc_nulls_last(),
            F.col("source_file").asc_nulls_last(),
            F.col("_payload_hash").asc()
        )
    )

    ranked = (
        valid.join(variants, "event_id", "inner")
        .withColumn(
            "_row_number",
            F.row_number().over(duplicate_window)
        )
        .withColumn(
            "dq_reason",
            F.when(
                F.col("_payload_variants") > 1,
                F.lit("CONFLICTING_EVENT_ID")
            )
            .when(
                F.col("_row_number") > 1,
                F.lit("DUPLICATE_EVENT_ID")
            )
            .otherwise(F.lit(""))
        )
        .drop(
            "_payload_hash",
            "_payload_variants",
            "_row_number"
        )
    )

    return (
        ranked.unionByName(invalid)
        .withColumn(
            "etl_processed_at",
            F.current_timestamp()
        )
        .withColumn(
            "dq_status",
            F.when(
                F.col("dq_reason") == "",
                F.lit("ACCEPTED")
            ).otherwise(
                F.lit("REJECTED")
            )
        )
    )


classified_df = classify_events(bronze_combined)

print("ETL TRANSFORMATION ENGINE READY")


# COMMAND ----------


# ==========================================
# CONTROLLED DATA QUALITY TESTING
# ==========================================

sample = (
    bronze_combined
    .filter(F.col("event_type") == "price_updated")
    .orderBy("event_id")
    .limit(1)
)

# Test 1: Original valid event.

valid_sample = sample

# Test 2: Identical duplicate.

duplicate_sample = sample

# Test 3: Invalid checkout price.

invalid_sample = (
    sample
    .withColumn(
        "event_id",
        F.concat(
            F.col("event_id"),
            F.lit("-INVALID-TEST")
        )
    )
    .withColumn(
        "checkout_price",
        F.lit(-100).cast("long")
    )
)

# Test 4: Two conflicting payloads with the same ID.

conflict_base = sample.withColumn(
    "event_id",
    F.concat(
        F.col("event_id"),
        F.lit("-CONFLICT-TEST")
    )
)

conflict_one = conflict_base.withColumn(
    "demand_score",
    F.lit(1)
)

conflict_two = conflict_base.withColumn(
    "demand_score",
    F.lit(2)
)

test_input = (
    valid_sample
    .unionByName(duplicate_sample)
    .unionByName(invalid_sample)
    .unionByName(conflict_one)
    .unionByName(conflict_two)
)

test_results = classify_events(test_input)

test_rows = test_results.select(
    "event_id",
    "dq_status",
    "dq_reason"
).collect()

assert len(test_rows) == 5

assert sum(
    row["dq_status"] == "ACCEPTED"
    for row in test_rows
) == 1

assert sum(
    row["dq_reason"] == "DUPLICATE_EVENT_ID"
    for row in test_rows
) == 1

assert sum(
    "INVALID_PRICING_DATA" in row["dq_reason"]
    for row in test_rows
) == 1

assert sum(
    row["dq_reason"] == "CONFLICTING_EVENT_ID"
    for row in test_rows
) == 2

print("PASS: Valid event accepted")
print("PASS: Identical duplicate rejected")
print("PASS: Invalid price rejected")
print("PASS: Conflicting payloads rejected")

print("\nALL 4 CONTROLLED DATA QUALITY TESTS PASSED")

display(
    spark.createDataFrame(test_rows)
)


# COMMAND ----------

classified_df.createOrReplaceTempView(
    "commerceiq_phase8_classified"
)

spark.sql(f"""
    CREATE OR REPLACE TABLE {AUDIT_TABLE}
    USING DELTA
    AS SELECT *
    FROM commerceiq_phase8_classified
""")

classified = spark.table(AUDIT_TABLE)

quality_summary = classified.groupBy(
    "dq_status"
).count()

display(quality_summary)

print("ETL CLASSIFICATION SNAPSHOT CREATED")

# COMMAND ----------


# ==========================================
# LOAD: REJECTED RECORDS
# ==========================================

classified = spark.table(AUDIT_TABLE)

rejected = classified.filter(
    F.col("dq_status") == "REJECTED"
)

rejected.createOrReplaceTempView(
    "commerceiq_rejected_stage"
)

spark.sql(f"""
    CREATE OR REPLACE TABLE
    {QUARANTINE_TABLE}

    USING DELTA

    AS SELECT *
    FROM commerceiq_rejected_stage
""")

print("QUARANTINE TABLE READY")


# ==========================================
# LOAD: CLEAN SILVER RECORDS
# ==========================================

accepted = classified.filter(
    F.col("dq_status") == "ACCEPTED"
)

for pipeline in PIPELINES:

    clean_df = (
        accepted
        .filter(F.col("pipeline") == pipeline)
        .select(*OUTPUT_COLUMNS)
    )

    temp_view = f"commerceiq_silver_{pipeline}"

    clean_df.createOrReplaceTempView(temp_view)

    target = SILVER_TABLES[pipeline]

    spark.sql(f"""
        CREATE OR REPLACE TABLE {target}

        USING DELTA

        AS SELECT *
        FROM {temp_view}
    """)

    print("SILVER TABLE READY:", target)


# ==========================================
# UNIFIED SILVER VIEW
# ==========================================

spark.sql("""
    CREATE OR REPLACE VIEW
    commerceiq.silver.all_events AS

    SELECT *
    FROM commerceiq.silver.orders

    UNION ALL

    SELECT *
    FROM commerceiq.silver.logistics

    UNION ALL

    SELECT *
    FROM commerceiq.silver.pricing
""")

print("\nALL SILVER TABLES READY")

print("UNIFIED SILVER EVENTS VIEW READY")

print("ETL LOADING COMPLETED")


# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN commerceiq.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     pipeline,
# MAGIC     source_mode,
# MAGIC     COUNT(*) AS total_events,
# MAGIC     COUNT(DISTINCT event_id) AS unique_events,
# MAGIC     COUNT(DISTINCT cart_id) AS unique_carts
# MAGIC
# MAGIC FROM commerceiq.silver.all_events
# MAGIC
# MAGIC GROUP BY pipeline, source_mode
# MAGIC
# MAGIC ORDER BY pipeline, source_mode;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     cart_id,
# MAGIC     event_seq,
# MAGIC     pipeline,
# MAGIC     event_type,
# MAGIC     cart_price,
# MAGIC     checkout_price,
# MAGIC     shipping_cost,
# MAGIC     delivery_days,
# MAGIC     reason,
# MAGIC     source_mode
# MAGIC
# MAGIC FROM commerceiq.silver.all_events
# MAGIC
# MAGIC WHERE cart_id = 'B-CART-00001'
# MAGIC
# MAGIC ORDER BY event_seq;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     dq_reason,
# MAGIC     pipeline,
# MAGIC     COUNT(*) AS rejected_events
# MAGIC
# MAGIC FROM commerceiq.operations.rejected_events
# MAGIC
# MAGIC GROUP BY dq_reason, pipeline
# MAGIC
# MAGIC ORDER BY rejected_events DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH input_data AS (
# MAGIC
# MAGIC     SELECT COUNT(*) AS input_events
# MAGIC     FROM commerceiq.operations.phase8_classified
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC accepted_data AS (
# MAGIC
# MAGIC     SELECT COUNT(*) AS accepted_events
# MAGIC     FROM commerceiq.silver.all_events
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC rejected_data AS (
# MAGIC
# MAGIC     SELECT COUNT(*) AS rejected_events
# MAGIC     FROM commerceiq.operations.rejected_events
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     input_events,
# MAGIC
# MAGIC     accepted_events,
# MAGIC
# MAGIC     rejected_events,
# MAGIC
# MAGIC     input_events
# MAGIC         - accepted_events
# MAGIC         - rejected_events AS unaccounted_events,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * accepted_events
# MAGIC         / NULLIF(input_events, 0),
# MAGIC         2
# MAGIC     ) AS data_quality_pass_rate
# MAGIC
# MAGIC FROM input_data
# MAGIC
# MAGIC CROSS JOIN accepted_data
# MAGIC
# MAGIC CROSS JOIN rejected_data;

# COMMAND ----------


# ==========================================
# PHASE 8 FINAL VALIDATION
# ==========================================

silver = spark.table(
    "commerceiq.silver.all_events"
)

quarantine = spark.table(
    QUARANTINE_TABLE
)

audit = spark.table(AUDIT_TABLE)

bronze_count = bronze_combined.count()

audit_count = audit.count()

silver_count = silver.count()

rejected_count = quarantine.count()


# CHECK 1: All Bronze input records classified

assert bronze_count == audit_count

print("PASS 1: All input events classified")


# CHECK 2: Complete ETL reconciliation

assert bronze_count == (
    silver_count + rejected_count
)

print("PASS 2: No unaccounted events")


# CHECK 3: No duplicate accepted events

assert silver_count == (
    silver.select("event_id")
    .distinct()
    .count()
)

print("PASS 3: No duplicate Silver event IDs")


# CHECK 4: Accepted records match classification

expected_accepted = (
    audit.filter(F.col("dq_status") == "ACCEPTED")
    .select(*OUTPUT_COLUMNS)
)

actual_accepted = silver.select(
    *OUTPUT_COLUMNS
)

assert (
    expected_accepted
    .exceptAll(actual_accepted)
    .limit(1)
    .count() == 0
)

assert (
    actual_accepted
    .exceptAll(expected_accepted)
    .limit(1)
    .count() == 0
)

print("PASS 4: Accepted records preserved correctly")


# CHECK 5: Rejected records match classification

expected_rejected = audit.filter(
    F.col("dq_status") == "REJECTED"
)

actual_rejected = quarantine.select(
    *expected_rejected.columns
)

assert (
    expected_rejected
    .exceptAll(actual_rejected)
    .limit(1)
    .count() == 0
)

assert (
    actual_rejected
    .exceptAll(expected_rejected)
    .limit(1)
    .count() == 0
)

print("PASS 5: Quarantine integrity verified")


# CHECK 6: Existing clean dataset preserved

assert rejected_count == 0, (
    "Unexpected rejected records. "
    "Inspect the quarantine table."
)

assert silver.select(
    "cart_id"
).distinct().count() == 2100

original_payload = bronze_combined.select(
    *EVENT_COLUMNS
)

clean_payload = silver.select(
    *EVENT_COLUMNS
)

assert (
    original_payload
    .exceptAll(clean_payload)
    .limit(1)
    .count() == 0
)

assert (
    clean_payload
    .exceptAll(original_payload)
    .limit(1)
    .count() == 0
)

print("PASS 6: All original clean payloads preserved")


# CHECK 7: Batch and streaming separation

cohort_rows = (
    silver.groupBy("source_mode")
    .agg(
        F.countDistinct("cart_id")
        .alias("carts")
    )
    .collect()
)

cohorts = {
    row["source_mode"]: row["carts"]
    for row in cohort_rows
}

assert cohorts == {
    "batch": 2000,
    "stream": 100
}

print("PASS 7: Batch and streaming cohorts verified")


# CHECK 8: Pipeline isolation and Delta format

for pipeline, table in SILVER_TABLES.items():

    df = spark.table(table)

    assert df.filter(
        F.col("pipeline").isNull()
        | (F.col("pipeline") != pipeline)
    ).count() == 0

    assert df.select(
        "cart_id"
    ).distinct().count() == 2100

    detail = spark.sql(
        f"DESCRIBE DETAIL {table}"
    ).first()

    assert detail["format"] == "delta"

print("PASS 8: Silver pipeline isolation and Delta format")


# CHECK 9: Controlled data quality tests

assert len(test_rows) == 5

assert sum(
    row["dq_status"] == "ACCEPTED"
    for row in test_rows
) == 1

assert sum(
    row["dq_reason"] == "DUPLICATE_EVENT_ID"
    for row in test_rows
) == 1

assert sum(
    "INVALID_PRICING_DATA" in row["dq_reason"]
    for row in test_rows
) == 1

assert sum(
    row["dq_reason"] == "CONFLICTING_EVENT_ID"
    for row in test_rows
) == 2

print("PASS 9: Controlled quality tests verified")


# CHECK 10: Bronze tables remain unchanged

bronze_versions_after = {
    table: latest_version(table)
    for table in BRONZE_TABLES.values()
}

assert (
    bronze_versions_before
    == bronze_versions_after
)

assert silver.filter(
    F.col("etl_processed_at").isNull()
).count() == 0

print("PASS 10: Bronze preservation and ETL metadata")


# ==========================================
# FINAL REPORT
# ==========================================

quality_rate = (
    100.0 * silver_count / bronze_count
    if bronze_count else 0
)

print("\n" + "=" * 55)

print("COMMERCEIQ PHASE 8 COMPLETED")

print("Bronze source tables: 6")

print("Silver Delta tables: 3")

print("Unified Silver view: 1")

print("Input events:", bronze_count)

print("Accepted events:", silver_count)

print("Rejected events:", rejected_count)

print(
    "Unaccounted events:",
    bronze_count - silver_count - rejected_count
)

print("Historical carts:", cohorts["batch"])

print("Streaming carts:", cohorts["stream"])

print("Total unique carts: 2100")

print(f"Data quality pass rate: {quality_rate:.2f}%")

print("Controlled quality tests: 4/4 PASSED")

print("Final validation: 10/10 PASSED")

print("=" * 55)


# COMMAND ----------


from pyspark.sql import functions as F

# Use a consistent time zone for daily analytics.

spark.sql("SET TIME ZONE 'UTC'")

CATALOG = "commerceiq"

PIPELINES = ["orders", "logistics", "pricing"]

ORDERS_TABLE = "commerceiq.silver.orders"

LOGISTICS_TABLE = "commerceiq.silver.logistics"

PRICING_TABLE = "commerceiq.silver.pricing"

JOURNEYS_TABLE = "commerceiq.gold.cart_journeys"

DAILY_TABLE = "commerceiq.gold.daily_funnel"

PRODUCT_TABLE = "commerceiq.gold.product_funnel"

orders = spark.table(ORDERS_TABLE)

logistics = spark.table(LOGISTICS_TABLE)

pricing = spark.table(PRICING_TABLE)

silver_events = spark.table(
    "commerceiq.silver.all_events"
)


# Record existing Bronze and Silver versions.

protected_tables = [
    f"commerceiq.bronze.{pipeline}_{mode}"
    for pipeline in PIPELINES
    for mode in ["batch", "stream"]
] + [
    ORDERS_TABLE,
    LOGISTICS_TABLE,
    PRICING_TABLE
]


def latest_version(table_name):

    return spark.sql(
        f"DESCRIBE HISTORY {table_name} LIMIT 1"
    ).first()["version"]


protected_versions_before = {
    table: latest_version(table)
    for table in protected_tables
}

print("MEDALLION CONFIGURATION READY")

print("Order events:", orders.count())

print("Logistics events:", logistics.count())

print("Pricing events:", pricing.count())

print(
    "Total unique carts:",
    silver_events.select("cart_id").distinct().count()
)


# COMMAND ----------


# ==========================================
# PRE-INTEGRATION DATA VALIDATION
# ==========================================

cart_events = orders.filter(
    F.col("event_type") == "cart_added"
)

delivery_quotes = logistics.filter(
    F.col("event_type") == "delivery_quote"
)

price_quotes = pricing.filter(
    F.col("event_type") == "price_updated"
)

shipments = logistics.filter(
    F.col("event_type") == "shipment_created"
)

# Each cart must have exactly one initial cart,
# delivery quotation and pricing quotation.

for name, df in [
    ("Cart creation", cart_events),
    ("Delivery quotation", delivery_quotes),
    ("Pricing quotation", price_quotes)
]:

    assert df.count() == 2100

    assert (
        df.select("cart_id").distinct().count()
        == 2100
    )

    print(f"PASS: {name} contains 2100 unique carts")


# Verify that all three datasets contain the same carts.

expected_carts = cart_events.select("cart_id")

for df in [delivery_quotes, price_quotes]:

    actual_carts = df.select("cart_id")

    assert (
        expected_carts.exceptAll(actual_carts)
        .limit(1).count() == 0
    )

    assert (
        actual_carts.exceptAll(expected_carts)
        .limit(1).count() == 0
    )


# Each event type appears at most once per cart
# in our synthetic customer journeys.

duplicate_stages = (
    silver_events
    .groupBy("cart_id", "event_type")
    .count()
    .filter(F.col("count") > 1)
)

assert duplicate_stages.count() == 0


# Verify consistent customer journey identifiers.

identity_conflicts = (
    silver_events
    .groupBy("cart_id")
    .agg(
        F.countDistinct(
            F.struct(
                "customer_id",
                "product_id",
                "warehouse_id",
                "source_mode",
                "channel",
                "city",
                "quantity",
                "currency"
            )
        ).alias("identity_variants")
    )
    .filter(F.col("identity_variants") != 1)
)

assert identity_conflicts.count() == 0

print("PASS: Cross-pipeline cart identities verified")

print("PASS: No duplicate customer journey stages")

print("\nPRE-INTEGRATION VALIDATION PASSED")


# COMMAND ----------


# ==========================================
# AGGREGATE ORDER EVENTS TO CART LEVEL
# ==========================================

def stage_flag(event_type):

    return F.max(
        F.when(
            F.col("event_type") == event_type,
            F.lit(1)
        ).otherwise(F.lit(0))
    )


def stage_time(event_type):

    return F.min(
        F.when(
            F.col("event_type") == event_type,
            F.col("event_time")
        )
    )


order_summary = orders.groupBy("cart_id").agg(

    F.max("customer_id").alias("customer_id"),

    F.max("product_id").alias("product_id"),

    F.max("warehouse_id").alias("warehouse_id"),

    F.max("city").alias("city"),

    F.max("channel").alias("channel"),

    F.max("source_mode").alias("source_mode"),

    F.max("quantity").alias("quantity"),

    F.max("currency").alias("currency"),

    stage_time("cart_added")
    .alias("cart_created_at"),

    stage_time("checkout_started")
    .alias("checkout_started_at"),

    stage_time("payment_attempted")
    .alias("payment_attempted_at"),

    stage_time("payment_success")
    .alias("payment_success_at"),

    stage_time("order_confirmed")
    .alias("purchased_at"),

    stage_flag("checkout_started")
    .alias("checkout_started"),

    stage_flag("payment_attempted")
    .alias("payment_attempted"),

    stage_flag("payment_success")
    .alias("payment_success"),

    stage_flag("payment_failed")
    .alias("payment_failed"),

    stage_flag("order_confirmed")
    .alias("purchased"),

    stage_flag("cart_exit")
    .alias("exited"),

    F.max(
        F.when(
            F.col("event_type") == "cart_added",
            F.col("cart_price")
        )
    ).alias("initial_cart_price"),

    F.max(
        F.when(
            F.col("event_type") == "payment_attempted",
            F.col("payment_method")
        )
    ).alias("payment_method"),

    F.max(
        F.when(
            F.col("event_type") == "order_confirmed",
            F.col("order_id")
        )
    ).alias("order_id"),

    F.max(
        F.when(
            F.col("event_type").isin(
                "cart_exit",
                "payment_failed"
            ),
            F.col("reason")
        )
    ).alias("recorded_reason"),

    F.sum(
        F.when(
            F.col("event_type") == "order_confirmed",
            F.coalesce(
                F.col("order_value"),
                F.lit(0)
            )
        ).otherwise(F.lit(0))
    ).alias("revenue"),

    F.count("*").alias("order_event_count")

)

assert order_summary.count() == 2100

print("ORDER EVENTS AGGREGATED SUCCESSFULLY")

display(order_summary.limit(10))


# COMMAND ----------


# ==========================================
# LOGISTICS SUMMARY
# ==========================================

logistics_summary = delivery_quotes.select(

    "cart_id",

    "shipping_cost",

    "delivery_days",

    "stock_available",

    "delivery_serviceable",

    F.col("event_time").alias("delivery_quote_at")

)

shipment_summary = shipments.select(

    "cart_id",

    F.col("order_id").alias("shipment_order_id"),

    F.col("event_time").alias("shipment_created_at")

)


# ==========================================
# PRICING SUMMARY
# ==========================================

pricing_summary = price_quotes.select(

    "cart_id",

    "cart_price",

    "checkout_price",

    "price_change_pct",

    "demand_score",

    "pricing_reason",

    F.col("event_time").alias("price_quote_at")

)


# ==========================================
# INTEGRATE ALL THREE PIPELINES
# ==========================================

cart_journeys = (

    order_summary

    .join(
        logistics_summary,
        "cart_id",
        "left"
    )

    .join(
        pricing_summary,
        "cart_id",
        "left"
    )

    .join(
        shipment_summary,
        "cart_id",
        "left"
    )

    .withColumn(
        "cart_date",
        F.to_date("cart_created_at")
    )

    .withColumn(
        "original_cart_value",
        F.col("cart_price") * F.col("quantity")
    )

    .withColumn(
        "checkout_total",
        (
            F.col("checkout_price")
            * F.col("quantity")
        ) + F.col("shipping_cost")
    )

    .withColumn(
        "price_difference",
        F.col("checkout_price")
        - F.col("cart_price")
    )

    .withColumn(
        "stock_sufficient",
        F.col("stock_available") >= F.col("quantity")
    )

    .withColumn(
        "journey_outcome",

        F.when(
            F.col("purchased") == 1,
            F.lit("PURCHASED")
        )

        .when(
            F.col("payment_failed") == 1,
            F.lit("PAYMENT_FAILED")
        )

        .when(
            F.col("exited") == 1,
            F.lit("RECORDED_EXIT")
        )

        .otherwise(
            F.lit("INCOMPLETE")
        )
    )

    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)


# Validate the integrated dataset.

assert cart_journeys.count() == 2100

assert (
    cart_journeys
    .select("cart_id")
    .distinct()
    .count() == 2100
)

invalid_journeys = cart_journeys.filter(

    F.col("cart_created_at").isNull()

    | F.col("price_quote_at").isNull()

    | F.col("delivery_quote_at").isNull()

    | F.col("checkout_total").isNull()

    | (
        F.col("initial_cart_price")
        != F.col("cart_price")
    )

    | (
        (F.col("purchased") == 1)
        & (
            (F.col("revenue") != F.col("checkout_total"))
            | F.col("order_id").isNull()
            | F.col("shipment_created_at").isNull()
            | ~F.col("order_id").eqNullSafe(
                F.col("shipment_order_id")
            )
        )
    )

    | (
        (F.col("purchased") == 0)
        & (
            (F.col("revenue") != 0)
            | F.col("shipment_created_at").isNotNull()
        )
    )

)

assert invalid_journeys.count() == 0

print("ALL THREE PIPELINES INTEGRATED")

print("Unique customer journeys: 2100")

print("Invalid journeys: 0")

display(
    cart_journeys.select(
        "cart_id",
        "source_mode",
        "cart_price",
        "checkout_price",
        "shipping_cost",
        "delivery_days",
        "checkout_total",
        "revenue",
        "purchased",
        "journey_outcome",
        "recorded_reason"
    ).limit(20)
)


# COMMAND ----------


# ==========================================
# LOGISTICS SUMMARY
# ==========================================

logistics_summary = delivery_quotes.select(

    "cart_id",

    "shipping_cost",

    "delivery_days",

    "stock_available",

    "delivery_serviceable",

    F.col("event_time").alias("delivery_quote_at")

)

shipment_summary = shipments.select(

    "cart_id",

    F.col("order_id").alias("shipment_order_id"),

    F.col("event_time").alias("shipment_created_at")

)


# ==========================================
# PRICING SUMMARY
# ==========================================

pricing_summary = price_quotes.select(

    "cart_id",

    "cart_price",

    "checkout_price",

    "price_change_pct",

    "demand_score",

    "pricing_reason",

    F.col("event_time").alias("price_quote_at")

)


# ==========================================
# INTEGRATE ALL THREE PIPELINES
# ==========================================

cart_journeys = (

    order_summary

    .join(
        logistics_summary,
        "cart_id",
        "left"
    )

    .join(
        pricing_summary,
        "cart_id",
        "left"
    )

    .join(
        shipment_summary,
        "cart_id",
        "left"
    )

    .withColumn(
        "cart_date",
        F.to_date("cart_created_at")
    )

    .withColumn(
        "original_cart_value",
        F.col("cart_price") * F.col("quantity")
    )

    .withColumn(
        "checkout_total",
        (
            F.col("checkout_price")
            * F.col("quantity")
        ) + F.col("shipping_cost")
    )

    .withColumn(
        "price_difference",
        F.col("checkout_price")
        - F.col("cart_price")
    )

    .withColumn(
        "stock_sufficient",
        F.col("stock_available") >= F.col("quantity")
    )

    .withColumn(
        "journey_outcome",

        F.when(
            F.col("purchased") == 1,
            F.lit("PURCHASED")
        )

        .when(
            F.col("payment_failed") == 1,
            F.lit("PAYMENT_FAILED")
        )

        .when(
            F.col("exited") == 1,
            F.lit("RECORDED_EXIT")
        )

        .otherwise(
            F.lit("INCOMPLETE")
        )
    )

    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)


# Validate the integrated dataset.

assert cart_journeys.count() == 2100

assert (
    cart_journeys
    .select("cart_id")
    .distinct()
    .count() == 2100
)

invalid_journeys = cart_journeys.filter(

    F.col("cart_created_at").isNull()

    | F.col("price_quote_at").isNull()

    | F.col("delivery_quote_at").isNull()

    | F.col("checkout_total").isNull()

    | (
        F.col("initial_cart_price")
        != F.col("cart_price")
    )

    | (
        (F.col("purchased") == 1)
        & (
            (F.col("revenue") != F.col("checkout_total"))
            | F.col("order_id").isNull()
            | F.col("shipment_created_at").isNull()
            | ~F.col("order_id").eqNullSafe(
                F.col("shipment_order_id")
            )
        )
    )

    | (
        (F.col("purchased") == 0)
        & (
            (F.col("revenue") != 0)
            | F.col("shipment_created_at").isNotNull()
        )
    )

)

assert invalid_journeys.count() == 0

print("ALL THREE PIPELINES INTEGRATED")

print("Unique customer journeys: 2100")

print("Invalid journeys: 0")

display(
    cart_journeys.select(
        "cart_id",
        "source_mode",
        "cart_price",
        "checkout_price",
        "shipping_cost",
        "delivery_days",
        "checkout_total",
        "revenue",
        "purchased",
        "journey_outcome",
        "recorded_reason"
    ).limit(20)
)


# COMMAND ----------

cart_journeys.createOrReplaceTempView(
    "commerceiq_phase9_journeys"
)

spark.sql("""
    CREATE OR REPLACE TABLE
    commerceiq.gold.cart_journeys

    USING DELTA

    AS SELECT *
    FROM commerceiq_phase9_journeys
""")

gold_journeys = spark.table(JOURNEYS_TABLE)

assert gold_journeys.count() == 2100

print("GOLD CUSTOMER JOURNEY TABLE CREATED")

print("Table:", JOURNEYS_TABLE)

print("Records:", gold_journeys.count())

print("Columns:", len(gold_journeys.columns))

# COMMAND ----------


# ==========================================
# REUSABLE FUNNEL AGGREGATION
# ==========================================

def build_funnel(df, grouping_columns):

    return (

        df.groupBy(*grouping_columns)

        .agg(

            F.count("*").alias("total_carts"),

            F.sum("checkout_started")
            .alias("checkout_started"),

            F.sum("payment_attempted")
            .alias("payment_attempted"),

            F.sum("payment_success")
            .alias("payment_success"),

            F.sum("payment_failed")
            .alias("payment_failed"),

            F.sum("purchased")
            .alias("purchased_carts"),

            F.sum("exited")
            .alias("recorded_exits"),

            F.sum("revenue")
            .alias("total_revenue"),

            F.round(
                F.avg("shipping_cost"), 2
            ).alias("average_shipping_cost"),

            F.round(
                F.avg("delivery_days"), 2
            ).alias("average_delivery_days"),

            F.round(
                F.avg("price_change_pct"), 2
            ).alias("average_price_change")

        )

        .withColumn(
            "not_purchased_carts",
            F.col("total_carts")
            - F.col("purchased_carts")
        )

        .withColumn(
            "observed_conversion_rate",
            F.round(
                100.0 * F.col("purchased_carts")
                / F.col("total_carts"),
                2
            )
        )

        .withColumn(
            "observed_non_purchase_rate",
            F.round(
                100.0 * F.col("not_purchased_carts")
                / F.col("total_carts"),
                2
            )
        )

        .withColumn(
            "average_order_value",

            F.when(
                F.col("purchased_carts") > 0,

                F.round(
                    F.col("total_revenue")
                    / F.col("purchased_carts"),
                    2
                )
            )
        )

    )


daily_funnel = build_funnel(
    gold_journeys,
    ["cart_date", "source_mode"]
)

daily_funnel.createOrReplaceTempView(
    "commerceiq_phase9_daily"
)

spark.sql("""
    CREATE OR REPLACE TABLE
    commerceiq.gold.daily_funnel

    USING DELTA

    AS SELECT *
    FROM commerceiq_phase9_daily
""")

print("DAILY FUNNEL GOLD TABLE CREATED")

display(
    spark.table(DAILY_TABLE)
    .orderBy("cart_date", "source_mode")
)


# COMMAND ----------


product_funnel = build_funnel(
    gold_journeys,
    ["product_id", "source_mode"]
)

product_funnel.createOrReplaceTempView(
    "commerceiq_phase9_product"
)

spark.sql("""
    CREATE OR REPLACE TABLE
    commerceiq.gold.product_funnel

    USING DELTA

    AS SELECT *
    FROM commerceiq_phase9_product
""")

print("PRODUCT FUNNEL GOLD TABLE CREATED")

display(
    spark.table(PRODUCT_TABLE)
    .orderBy(
        F.col("total_revenue").desc()
    )
)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     source_mode,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(checkout_started)
# MAGIC         AS checkout_started,
# MAGIC
# MAGIC     SUM(payment_attempted)
# MAGIC         AS payment_attempted,
# MAGIC
# MAGIC     SUM(payment_success)
# MAGIC         AS successful_payments,
# MAGIC
# MAGIC     SUM(purchased)
# MAGIC         AS purchased_carts,
# MAGIC
# MAGIC     COUNT(*) - SUM(purchased)
# MAGIC         AS not_purchased_carts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS observed_conversion_rate,
# MAGIC
# MAGIC     SUM(revenue) AS total_revenue
# MAGIC
# MAGIC FROM commerceiq.gold.cart_journeys
# MAGIC
# MAGIC GROUP BY source_mode
# MAGIC
# MAGIC ORDER BY source_mode;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS carts_added,
# MAGIC
# MAGIC     SUM(checkout_started)
# MAGIC         AS checkout_started,
# MAGIC
# MAGIC     SUM(payment_attempted)
# MAGIC         AS payment_attempted,
# MAGIC
# MAGIC     SUM(payment_success)
# MAGIC         AS payment_success,
# MAGIC
# MAGIC     SUM(purchased)
# MAGIC         AS purchases
# MAGIC
# MAGIC FROM commerceiq.gold.cart_journeys;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC
# MAGIC     SUM(f.total_carts)
# MAGIC         AS total_carts,
# MAGIC
# MAGIC     SUM(f.purchased_carts)
# MAGIC         AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(f.purchased_carts)
# MAGIC         / SUM(f.total_carts),
# MAGIC         2
# MAGIC     ) AS observed_conversion_rate,
# MAGIC
# MAGIC     SUM(f.total_revenue)
# MAGIC         AS total_revenue
# MAGIC
# MAGIC FROM commerceiq.gold.product_funnel f
# MAGIC
# MAGIC JOIN commerceiq.source.products p
# MAGIC     ON f.product_id = p.product_id
# MAGIC
# MAGIC GROUP BY
# MAGIC     p.product_name,
# MAGIC     p.category
# MAGIC
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     journey_outcome,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT(*)
# MAGIC         / SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS percentage_of_carts
# MAGIC
# MAGIC FROM commerceiq.gold.cart_journeys
# MAGIC
# MAGIC GROUP BY journey_outcome
# MAGIC
# MAGIC ORDER BY total_carts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN commerceiq.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Silver Orders' AS dataset,
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT cart_id) AS unique_carts
# MAGIC FROM commerceiq.silver.orders
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Logistics',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.silver.logistics
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Pricing',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.silver.pricing
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Gold Customer Journeys',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT cart_id)
# MAGIC FROM commerceiq.gold.cart_journeys;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY commerceiq.gold.cart_journeys;

# COMMAND ----------


# ==========================================
# PHASE 9 FINAL VALIDATION
# ==========================================

gold = spark.table(JOURNEYS_TABLE)

daily = spark.table(DAILY_TABLE)

product = spark.table(PRODUCT_TABLE)

gold_summary = gold.agg(

    F.count("*").alias("carts"),

    F.countDistinct("cart_id")
    .alias("unique_carts"),

    F.sum("purchased")
    .alias("purchases"),

    F.sum("revenue")
    .alias("revenue")

).first()


# CHECK 1: Correct Gold granularity

assert gold_summary["carts"] == 2100

assert gold_summary["unique_carts"] == 2100

print("PASS 1: One Gold record per cart")


# CHECK 2: Historical and streaming cohorts

cohorts = {
    row["source_mode"]: row["count"]

    for row in (
        gold.groupBy("source_mode")
        .count()
        .collect()
    )
}

assert cohorts == {
    "batch": 2000,
    "stream": 100
}

print("PASS 2: Batch and streaming cohorts preserved")


# CHECK 3: Source and Gold cart identity

source_cart_ids = silver_events.select(
    "cart_id"
).distinct()

gold_cart_ids = gold.select("cart_id")

assert (
    source_cart_ids.exceptAll(gold_cart_ids)
    .limit(1).count() == 0
)

assert (
    gold_cart_ids.exceptAll(source_cart_ids)
    .limit(1).count() == 0
)

print("PASS 3: No customer carts lost")


# CHECK 4: Complete three-pipeline integration

missing_data = gold.filter(

    F.col("cart_price").isNull()

    | F.col("checkout_price").isNull()

    | F.col("price_change_pct").isNull()

    | F.col("shipping_cost").isNull()

    | F.col("delivery_days").isNull()

    | F.col("stock_available").isNull()

    | F.col("delivery_serviceable").isNull()

    | F.col("cart_created_at").isNull()

    | F.col("price_quote_at").isNull()

    | F.col("delivery_quote_at").isNull()

    | F.col("cart_date").isNull()

)

assert missing_data.count() == 0

print("PASS 4: All three pipelines integrated")


# CHECK 5: Correct conversion sequence

invalid_funnel = gold.filter(

    (F.col("purchased") > F.col("payment_success"))

    | (
        F.col("payment_success")
        > F.col("payment_attempted")
    )

    | (
        F.col("payment_attempted")
        > F.col("checkout_started")
    )

    | (
        (F.col("payment_failed") == 1)
        & (F.col("payment_success") == 1)
    )

    | (
        (F.col("exited") == 1)
        & (F.col("purchased") == 1)
    )

)

assert invalid_funnel.count() == 0

print("PASS 5: Conversion sequence verified")


# CHECK 6: Purchase and revenue reconciliation

confirmed_orders = orders.filter(
    F.col("event_type") == "order_confirmed"
)

source_sales = confirmed_orders.agg(
    F.countDistinct("cart_id").alias("purchases"),
    F.sum("order_value").alias("revenue")
).first()

assert gold_summary["purchases"] == (
    source_sales["purchases"]
)

assert gold_summary["revenue"] == (
    source_sales["revenue"]
)

assert gold.filter(

    (
        (F.col("purchased") == 1)
        & (
            (F.col("revenue") != F.col("checkout_total"))
            | (~F.col("stock_sufficient"))
            | (~F.col("delivery_serviceable"))
        )
    )

    | (
        (F.col("purchased") == 0)
        & (F.col("revenue") != 0)
    )

).count() == 0

print("PASS 6: Revenue and purchase consistency")


# CHECK 7: Event timestamp sequencing

invalid_timestamps = gold.filter(

    (F.col("price_quote_at") < F.col("cart_created_at"))

    | (
        F.col("delivery_quote_at")
        < F.col("price_quote_at")
    )

    | (
        F.col("checkout_started_at").isNotNull()
        & (
            F.col("checkout_started_at")
            < F.col("delivery_quote_at")
        )
    )

    | (
        (F.col("payment_attempted") == 1)
        & (
            F.col("payment_attempted_at").isNull()
            | F.col("checkout_started_at").isNull()
            | (
                F.col("payment_attempted_at")
                < F.col("checkout_started_at")
            )
        )
    )

    | (
        (F.col("payment_success") == 1)
        & (
            F.col("payment_success_at").isNull()
            | F.col("payment_attempted_at").isNull()
            | (
                F.col("payment_success_at")
                < F.col("payment_attempted_at")
            )
        )
    )

    | (
        (F.col("purchased") == 1)
        & (
            F.col("purchased_at").isNull()
            | F.col("payment_success_at").isNull()
            | F.col("shipment_created_at").isNull()
            | (
                F.col("purchased_at")
                < F.col("payment_success_at")
            )
            | (
                F.col("shipment_created_at")
                < F.col("purchased_at")
            )
        )
    )

)

assert invalid_timestamps.count() == 0

print("PASS 7: Customer journey timestamps verified")


# CHECK 8: Daily funnel reconciliation

daily_totals = daily.agg(
    F.sum("total_carts").alias("carts"),
    F.sum("purchased_carts").alias("purchases"),
    F.sum("total_revenue").alias("revenue")
).first()

assert daily_totals.asDict() == {

    "carts": gold_summary["carts"],

    "purchases": gold_summary["purchases"],

    "revenue": gold_summary["revenue"]
}

assert (
    daily.select("cart_date", "source_mode")
    .distinct().count() == daily.count()
)

print("PASS 8: Daily aggregates reconciled")


# CHECK 9: Product funnel reconciliation

product_totals = product.agg(
    F.sum("total_carts").alias("carts"),
    F.sum("purchased_carts").alias("purchases"),
    F.sum("total_revenue").alias("revenue")
).first()

assert product_totals.asDict() == {

    "carts": gold_summary["carts"],

    "purchases": gold_summary["purchases"],

    "revenue": gold_summary["revenue"]
}

assert (
    product.select("product_id", "source_mode")
    .distinct().count() == product.count()
)

assert (
    product.select("product_id")
    .distinct().count() == 12
)

for df in [daily, product]:

    assert df.filter(

        F.col("observed_conversion_rate").isNull()

        | (
            ~F.col("observed_conversion_rate")
            .between(0, 100)
        )

        | (
            F.col("purchased_carts")
            > F.col("total_carts")
        )

    ).count() == 0

print("PASS 9: Product aggregates reconciled")


# CHECK 10: Delta storage and layer preservation

for table in [
    JOURNEYS_TABLE,
    DAILY_TABLE,
    PRODUCT_TABLE
]:

    detail = spark.sql(
        f"DESCRIBE DETAIL {table}"
    ).first()

    assert detail["format"] == "delta"

protected_versions_after = {
    table: latest_version(table)
    for table in protected_tables
}

assert (
    protected_versions_before
    == protected_versions_after
)

print("PASS 10: Bronze and Silver preserved")


# ==========================================
# FINAL REPORT
# ==========================================

conversion = (
    100.0 * gold_summary["purchases"]
    / gold_summary["carts"]
)

print("\n" + "=" * 55)

print("COMMERCEIQ PHASE 9 COMPLETED")

print("Bronze Delta tables: 6")

print("Silver Delta tables: 3")

print("Gold Delta tables: 3")

print("Historical carts:", cohorts["batch"])

print("Streaming carts:", cohorts["stream"])

print("Total unique carts:", gold_summary["carts"])

print("Successful purchases:", gold_summary["purchases"])

print("Simulated revenue:", gold_summary["revenue"])

print(f"Observed conversion rate: {conversion:.2f}%")

print("Duplicate customer journeys: 0")

print("Lost customer carts: 0")

print("Medallion layers: 3/3 IMPLEMENTED")

print("Validation: 10/10 PASSED")

print("=" * 55)


# COMMAND ----------

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

GOLD = "commerceiq.gold"

JOURNEYS_TABLE = f"{GOLD}.cart_journeys"

FACT_TABLE = f"{GOLD}.fact_cart_conversion"

DIMENSIONS = {
    "customer": f"{GOLD}.dim_customer",
    "product": f"{GOLD}.dim_product",
    "warehouse": f"{GOLD}.dim_warehouse",
    "date": f"{GOLD}.dim_date",
    "channel": f"{GOLD}.dim_channel",
    "payment": f"{GOLD}.dim_payment"
}

journeys = spark.table(JOURNEYS_TABLE)

customers = spark.table(
    "commerceiq.source.customers"
)

products = spark.table(
    "commerceiq.source.products"
)

warehouses = spark.table(
    "commerceiq.source.warehouses"
)

protected_tables = [
    f"commerceiq.bronze.{pipeline}_{mode}"
    for pipeline in ["orders", "logistics", "pricing"]
    for mode in ["batch", "stream"]
] + [
    "commerceiq.silver.orders",
    "commerceiq.silver.logistics",
    "commerceiq.silver.pricing",
    "commerceiq.source.customers",
    "commerceiq.source.products",
    "commerceiq.source.warehouses",
    JOURNEYS_TABLE,
    f"{GOLD}.daily_funnel",
    f"{GOLD}.product_funnel"
]


def latest_version(table):

    return spark.sql(
        f"DESCRIBE HISTORY {table} LIMIT 1"
    ).first()["version"]


protected_versions_before = {
    table: latest_version(table)
    for table in protected_tables
}

assert journeys.count() == 2100

print("DIMENSIONAL WAREHOUSE CONFIGURATION READY")

print("Source customer journeys:", journeys.count())

print("Dimension tables planned:", len(DIMENSIONS))

print("Fact tables planned: 1")

# COMMAND ----------

def surrogate_key(domain, natural_column):

    return F.sha2(

        F.concat(

            F.lit(f"{domain}:"),

            F.col(natural_column).cast("string")

        ),

        256

    )


display(
    customers.select(
        "customer_id",

        surrogate_key(
            "customer",
            "customer_id"
        ).alias("customer_key")
    ).limit(5)
)

print("SURROGATE KEY GENERATOR READY")

# COMMAND ----------


# ==========================================
# CUSTOMER DIMENSION
# ==========================================

dim_customer = (

    customers

    .withColumn(
        "customer_key",
        surrogate_key(
            "customer", "customer_id"
        )
    )

    .select(
        "customer_key",
        "customer_id",
        "customer_name",
        "city",
        "pincode",
        "customer_segment"
    )

)


# ==========================================
# PRODUCT DIMENSION
# ==========================================

dim_product = (

    products

    .withColumn(
        "product_key",
        surrogate_key(
            "product", "product_id"
        )
    )

    .select(
        "product_key",
        "product_id",
        "product_name",
        "category",
        "base_price"
    )

)


# ==========================================
# WAREHOUSE DIMENSION
# ==========================================

dim_warehouse = (

    warehouses

    .withColumn(
        "warehouse_key",
        surrogate_key(
            "warehouse", "warehouse_id"
        )
    )

    .select(
        "warehouse_key",
        "warehouse_id",
        "warehouse_name",
        "city",
        "region"
    )

)


# ==========================================
# DATE DIMENSION
# ==========================================

date_bounds = journeys.agg(

    F.min("cart_date").alias("start_date"),

    F.max("cart_date").alias("end_date")

)

dim_date = (

    date_bounds

    .select(
        F.explode(
            F.sequence(
                F.col("start_date"),
                F.col("end_date")
            )
        ).alias("calendar_date")
    )

    .withColumn(
        "date_key",
        F.date_format(
            "calendar_date",
            "yyyyMMdd"
        ).cast("int")
    )

    .withColumn(
        "year",
        F.year("calendar_date")
    )

    .withColumn(
        "quarter",
        F.quarter("calendar_date")
    )

    .withColumn(
        "month",
        F.month("calendar_date")
    )

    .withColumn(
        "month_name",
        F.date_format(
            "calendar_date", "MMMM"
        )
    )

    .withColumn(
        "day_of_month",
        F.dayofmonth("calendar_date")
    )

    .withColumn(
        "day_name",
        F.date_format(
            "calendar_date", "EEEE"
        )
    )

    .withColumn(
        "week_of_year",
        F.weekofyear("calendar_date")
    )

    .withColumn(
        "is_weekend",
        F.dayofweek("calendar_date").isin(1, 7)
    )

    .select(
        "date_key",
        "calendar_date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day_of_month",
        "day_name",
        "week_of_year",
        "is_weekend"
    )

)


# ==========================================
# CHANNEL DIMENSION
# ==========================================

dim_channel = (

    journeys

    .select("channel")

    .distinct()

    .withColumn(
        "channel_key",
        surrogate_key(
            "channel", "channel"
        )
    )

    .withColumn(
        "device_category",

        F.when(
            F.col("channel") == "Web",
            F.lit("Browser")
        ).otherwise(
            F.lit("Mobile")
        )
    )

    .select(
        "channel_key",
        "channel",
        "device_category"
    )

)


# ==========================================
# PAYMENT DIMENSION
# ==========================================

# A payment attempt must have a payment method.

assert journeys.filter(
    (F.col("payment_attempted") == 1)
    & F.col("payment_method").isNull()
).count() == 0


payment_members = (

    journeys

    .select(
        F.coalesce(
            F.col("payment_method"),
            F.lit("NOT_ATTEMPTED")
        ).alias("payment_method_name")
    )

    .unionByName(
        spark.createDataFrame(
            [("NOT_ATTEMPTED",)],
            "payment_method_name STRING"
        )
    )

    .distinct()

)

dim_payment = (

    payment_members

    .withColumn(
        "payment_key",

        surrogate_key(
            "payment",
            "payment_method_name"
        )
    )

    .withColumn(
        "is_payment_method",

        F.col("payment_method_name")
        != "NOT_ATTEMPTED"
    )

    .select(
        "payment_key",
        "payment_method_name",
        "is_payment_method"
    )

)


# ==========================================
# REGISTER DIMENSION DEFINITIONS
# ==========================================

dimension_frames = {

    "customer": (
        dim_customer,
        "customer_key",
        "customer_id"
    ),

    "product": (
        dim_product,
        "product_key",
        "product_id"
    ),

    "warehouse": (
        dim_warehouse,
        "warehouse_key",
        "warehouse_id"
    ),

    "date": (
        dim_date,
        "date_key",
        "calendar_date"
    ),

    "channel": (
        dim_channel,
        "channel_key",
        "channel"
    ),

    "payment": (
        dim_payment,
        "payment_key",
        "payment_method_name"
    )

}

for name, (df, key, natural_key) in dimension_frames.items():

    print(name, "dimension records:", df.count())

print("\nALL SIX DIMENSION DATAFRAMES READY")


# COMMAND ----------

for name, (df, key, natural_key) in dimension_frames.items():

    summary = df.agg(

        F.count("*").alias("records"),

        F.countDistinct(key)
        .alias("unique_keys"),

        F.countDistinct(natural_key)
        .alias("unique_natural_keys")

    ).first()

    assert summary["records"] > 0

    assert (
        summary["records"]
        == summary["unique_keys"]
    )

    assert (
        summary["records"]
        == summary["unique_natural_keys"]
    )

    assert df.filter(
        F.col(key).isNull()
        | F.col(natural_key).isNull()
    ).count() == 0

    print(f"PASS: {name} dimension keys verified")


assert dim_customer.count() == 500

assert dim_product.count() == 12

assert dim_warehouse.count() == 6

assert dim_channel.count() == 3

print("\nALL DIMENSION INTEGRITY CHECKS PASSED")

# COMMAND ----------


# ==========================================
# DIMENSIONAL TABLE LOADING ENGINE
# ==========================================

def load_dimensional_table(
    dataframe,
    table,
    primary_key,
    foreign_keys=None,
    additional_required=None
):

    foreign_keys = foreign_keys or []

    additional_required = (
        additional_required or []
    )

    required_columns = {

        primary_key,

        *[fk[0] for fk in foreign_keys],

        *additional_required

    }

    definitions = []

    for field in dataframe.schema.fields:

        nullable_clause = (
            " NOT NULL"
            if field.name in required_columns
            else ""
        )

        definitions.append(

            f"`{field.name}` "
            f"{field.dataType.simpleString()}"
            f"{nullable_clause}"

        )

    short_name = table.split(".")[-1]

    definitions.append(

        f"CONSTRAINT pk_{short_name} "

        f"PRIMARY KEY (`{primary_key}`)"

    )

    for column, parent_table, parent_key in foreign_keys:

        definitions.append(

            f"CONSTRAINT fk_{short_name}_{column} "

            f"FOREIGN KEY (`{column}`) "

            f"REFERENCES {parent_table} "

            f"(`{parent_key}`)"

        )

    schema_sql = ",\n".join(definitions)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (

            {schema_sql}

        )

        USING DELTA
    """)

    temp_view = f"commerceiq_load_{short_name}"

    dataframe.createOrReplaceTempView(
        temp_view
    )

    column_list = ", ".join(
        f"`{column}`"
        for column in dataframe.columns
    )

    # Refresh only this dedicated dimensional table.
    # Preserve its constraints and table definition.

    spark.sql(f"""
        INSERT OVERWRITE TABLE {table}

        SELECT {column_list}

        FROM {temp_view}
    """)

    print("READY:", table)


# ==========================================
# LOAD ALL SIX DIMENSIONS
# ==========================================

for name, (df, key, natural_key) in dimension_frames.items():

    load_dimensional_table(

        dataframe=df,

        table=DIMENSIONS[name],

        primary_key=key,

        additional_required=[natural_key]

    )

print("\nALL SIX DIMENSION DELTA TABLES CREATED")


# COMMAND ----------


# ==========================================
# READ PERSISTED DIMENSION KEY LOOKUPS
# ==========================================

customer_lookup = (

    spark.table(DIMENSIONS["customer"])

    .select(
        "customer_id",
        "customer_key"
    )

)

product_lookup = (

    spark.table(DIMENSIONS["product"])

    .select(
        "product_id",
        "product_key"
    )

)

warehouse_lookup = (

    spark.table(DIMENSIONS["warehouse"])

    .select(
        "warehouse_id",
        "warehouse_key"
    )

)

date_lookup = (

    spark.table(DIMENSIONS["date"])

    .select(

        F.col("calendar_date")
        .alias("cart_date"),

        "date_key"

    )

)

channel_lookup = (

    spark.table(DIMENSIONS["channel"])

    .select(
        "channel",
        "channel_key"
    )

)

payment_lookup = (

    spark.table(DIMENSIONS["payment"])

    .select(
        "payment_method_name",
        "payment_key"
    )

)


# ==========================================
# REPLACE BUSINESS REFERENCES WITH KEYS
# ==========================================

fact_joined = (

    journeys

    .withColumn(
        "payment_method_name",

        F.coalesce(
            F.col("payment_method"),
            F.lit("NOT_ATTEMPTED")
        )
    )

    .join(
        customer_lookup,
        "customer_id",
        "left"
    )

    .join(
        product_lookup,
        "product_id",
        "left"
    )

    .join(
        warehouse_lookup,
        "warehouse_id",
        "left"
    )

    .join(
        date_lookup,
        "cart_date",
        "left"
    )

    .join(
        channel_lookup,
        "channel",
        "left"
    )

    .join(
        payment_lookup,
        "payment_method_name",
        "left"
    )

    .withColumn(
        "cart_key",
        surrogate_key(
            "cart", "cart_id"
        )
    )

)


FACT_KEYS = [
    "cart_key",
    "customer_key",
    "product_key",
    "warehouse_key",
    "date_key",
    "channel_key",
    "payment_key"
]

dimension_attributes = {

    "customer_id",

    "product_id",

    "warehouse_id",

    "cart_date",

    "channel",

    "payment_method"

}

remaining_columns = [

    column

    for column in journeys.columns

    if column not in dimension_attributes

]

fact_df = fact_joined.select(

    *FACT_KEYS,

    *remaining_columns

)


# ==========================================
# FACT INTEGRITY BEFORE LOADING
# ==========================================

assert fact_df.count() == 2100

assert (
    fact_df.select("cart_key")
    .distinct().count() == 2100
)

assert (
    fact_df.select("cart_id")
    .distinct().count() == 2100
)

for key in FACT_KEYS:

    assert fact_df.filter(
        F.col(key).isNull()
    ).count() == 0

    print(f"PASS: {key} has no missing values")

print("\nFACT DATAFRAME READY")

print("Fact records:", fact_df.count())

display(
    fact_df.select(
        "cart_id",
        "date_key",
        "quantity",
        "checkout_total",
        "purchased",
        "revenue",
        "source_mode"
    ).limit(10)
)


# COMMAND ----------


# ==========================================
# FOREIGN KEY RELATIONSHIPS
# ==========================================

FACT_FOREIGN_KEYS = [

    (
        "customer_key",
        DIMENSIONS["customer"],
        "customer_key"
    ),

    (
        "product_key",
        DIMENSIONS["product"],
        "product_key"
    ),

    (
        "warehouse_key",
        DIMENSIONS["warehouse"],
        "warehouse_key"
    ),

    (
        "date_key",
        DIMENSIONS["date"],
        "date_key"
    ),

    (
        "channel_key",
        DIMENSIONS["channel"],
        "channel_key"
    ),

    (
        "payment_key",
        DIMENSIONS["payment"],
        "payment_key"
    )

]


load_dimensional_table(

    dataframe=fact_df,

    table=FACT_TABLE,

    primary_key="cart_key",

    foreign_keys=FACT_FOREIGN_KEYS,

    additional_required=["cart_id"]

)

fact = spark.table(FACT_TABLE)

assert fact.count() == 2100

print("\nSTAR SCHEMA CREATED SUCCESSFULLY")

print("Dimension tables: 6")

print("Fact tables: 1")

print("Fact records:", fact.count())

print("Declared foreign keys: 6")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_name,
# MAGIC     constraint_name,
# MAGIC     constraint_type
# MAGIC
# MAGIC FROM commerceiq.information_schema.table_constraints
# MAGIC
# MAGIC WHERE table_schema = 'gold'
# MAGIC
# MAGIC AND table_name IN (
# MAGIC     'dim_customer',
# MAGIC     'dim_product',
# MAGIC     'dim_warehouse',
# MAGIC     'dim_date',
# MAGIC     'dim_channel',
# MAGIC     'dim_payment',
# MAGIC     'fact_cart_conversion'
# MAGIC )
# MAGIC
# MAGIC ORDER BY table_name, constraint_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     constraint_name,
# MAGIC     unique_constraint_name
# MAGIC
# MAGIC FROM commerceiq.information_schema.referential_constraints
# MAGIC
# MAGIC WHERE constraint_schema = 'gold'
# MAGIC
# MAGIC AND constraint_name LIKE 'fk_fact_cart_conversion_%'
# MAGIC
# MAGIC ORDER BY constraint_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(purchased) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS conversion_rate,
# MAGIC
# MAGIC     SUM(revenue) AS total_revenue
# MAGIC
# MAGIC FROM commerceiq.gold.fact_cart_conversion
# MAGIC
# MAGIC WHERE source_mode = 'stream';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.product_name,
# MAGIC
# MAGIC     c.customer_segment,
# MAGIC
# MAGIC     ch.channel,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(f.purchased) AS purchases,
# MAGIC
# MAGIC     SUM(f.revenue) AS total_revenue
# MAGIC
# MAGIC FROM commerceiq.gold.fact_cart_conversion f
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_product p
# MAGIC     ON f.product_key = p.product_key
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_customer c
# MAGIC     ON f.customer_key = c.customer_key
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_channel ch
# MAGIC     ON f.channel_key = ch.channel_key
# MAGIC
# MAGIC WHERE p.category = 'Electronics'
# MAGIC
# MAGIC AND c.customer_segment IN ('Premium', 'Returning')
# MAGIC
# MAGIC AND ch.channel IN ('Android', 'iOS')
# MAGIC
# MAGIC GROUP BY
# MAGIC     p.product_name,
# MAGIC     c.customer_segment,
# MAGIC     ch.channel
# MAGIC
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     d.year,
# MAGIC
# MAGIC     d.month,
# MAGIC
# MAGIC     d.calendar_date,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(f.purchased) AS purchases,
# MAGIC
# MAGIC     SUM(f.revenue) AS total_revenue
# MAGIC
# MAGIC FROM commerceiq.gold.fact_cart_conversion f
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC GROUP BY ROLLUP (
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC     d.calendar_date
# MAGIC )
# MAGIC
# MAGIC ORDER BY
# MAGIC     d.year NULLS LAST,
# MAGIC     d.month NULLS LAST,
# MAGIC     d.calendar_date NULLS LAST;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.category,
# MAGIC     p.product_name,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(f.purchased) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(f.purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS conversion_rate,
# MAGIC
# MAGIC     SUM(f.revenue) AS total_revenue
# MAGIC
# MAGIC FROM commerceiq.gold.fact_cart_conversion f
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_product p
# MAGIC     ON f.product_key = p.product_key
# MAGIC
# MAGIC GROUP BY
# MAGIC     p.category,
# MAGIC     p.product_name
# MAGIC
# MAGIC ORDER BY
# MAGIC     p.category,
# MAGIC     total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC
# MAGIC FROM (
# MAGIC
# MAGIC     SELECT
# MAGIC         c.customer_segment,
# MAGIC
# MAGIC         ch.channel,
# MAGIC
# MAGIC         CAST(f.purchased AS DOUBLE)
# MAGIC             AS purchased
# MAGIC
# MAGIC     FROM commerceiq.gold.fact_cart_conversion f
# MAGIC
# MAGIC     JOIN commerceiq.gold.dim_customer c
# MAGIC         ON f.customer_key = c.customer_key
# MAGIC
# MAGIC     JOIN commerceiq.gold.dim_channel ch
# MAGIC         ON f.channel_key = ch.channel_key
# MAGIC
# MAGIC )
# MAGIC
# MAGIC PIVOT (
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * AVG(purchased),
# MAGIC         2
# MAGIC     )
# MAGIC
# MAGIC     FOR channel IN (
# MAGIC         'Web',
# MAGIC         'Android',
# MAGIC         'iOS'
# MAGIC     )
# MAGIC
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     w.region,
# MAGIC
# MAGIC     w.warehouse_name,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(f.purchased) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(f.shipping_cost), 2
# MAGIC     ) AS average_shipping_cost,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(f.delivery_days), 2
# MAGIC     ) AS average_delivery_days,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(f.purchased) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS conversion_rate,
# MAGIC
# MAGIC     SUM(f.revenue) AS total_revenue
# MAGIC
# MAGIC FROM commerceiq.gold.fact_cart_conversion f
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_warehouse w
# MAGIC     ON f.warehouse_key = w.warehouse_key
# MAGIC
# MAGIC GROUP BY
# MAGIC     w.region,
# MAGIC     w.warehouse_name
# MAGIC
# MAGIC ORDER BY conversion_rate DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.payment_method_name,
# MAGIC
# MAGIC     COUNT(*) AS payment_attempts,
# MAGIC
# MAGIC     SUM(f.payment_success)
# MAGIC         AS successful_payments,
# MAGIC
# MAGIC     SUM(f.payment_failed)
# MAGIC         AS failed_payments,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(f.payment_success)
# MAGIC         / COUNT(*),
# MAGIC         2
# MAGIC     ) AS payment_success_rate
# MAGIC
# MAGIC FROM commerceiq.gold.fact_cart_conversion f
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_payment p
# MAGIC     ON f.payment_key = p.payment_key
# MAGIC
# MAGIC WHERE f.payment_attempted = 1
# MAGIC
# MAGIC GROUP BY p.payment_method_name
# MAGIC
# MAGIC ORDER BY payment_success_rate DESC;

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC commerceiq.gold.vw_cart_conversion_star AS
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     f.*,
# MAGIC
# MAGIC     d.calendar_date AS cart_date,
# MAGIC
# MAGIC     d.year AS cart_year,
# MAGIC
# MAGIC     d.month AS cart_month,
# MAGIC
# MAGIC     d.month_name,
# MAGIC
# MAGIC     d.day_name,
# MAGIC
# MAGIC     d.is_weekend,
# MAGIC
# MAGIC     c.customer_id,
# MAGIC
# MAGIC     c.customer_name,
# MAGIC
# MAGIC     c.customer_segment,
# MAGIC
# MAGIC     c.city AS customer_city,
# MAGIC
# MAGIC     c.pincode,
# MAGIC
# MAGIC     p.product_id,
# MAGIC
# MAGIC     p.product_name,
# MAGIC
# MAGIC     p.category AS product_category,
# MAGIC
# MAGIC     p.base_price,
# MAGIC
# MAGIC     w.warehouse_id,
# MAGIC
# MAGIC     w.warehouse_name,
# MAGIC
# MAGIC     w.city AS warehouse_city,
# MAGIC
# MAGIC     w.region AS warehouse_region,
# MAGIC
# MAGIC     ch.channel,
# MAGIC
# MAGIC     pay.payment_method_name
# MAGIC
# MAGIC FROM commerceiq.gold.fact_cart_conversion f
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_customer c
# MAGIC     ON f.customer_key = c.customer_key
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_product p
# MAGIC     ON f.product_key = p.product_key
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_warehouse w
# MAGIC     ON f.warehouse_key = w.warehouse_key
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_channel ch
# MAGIC     ON f.channel_key = ch.channel_key
# MAGIC
# MAGIC JOIN commerceiq.gold.dim_payment pay
# MAGIC     ON f.payment_key = pay.payment_key;
# MAGIC

# COMMAND ----------


# ==========================================
# PHASE 10 FINAL VALIDATION
# ==========================================

fact = spark.table(FACT_TABLE)

star = spark.table(
    "commerceiq.gold.vw_cart_conversion_star"
)


# CHECK 1: All dimension sizes and source data

for name, (expected_df, key, natural_key) in dimension_frames.items():

    actual_df = spark.table(
        DIMENSIONS[name]
    ).select(*expected_df.columns)

    assert actual_df.count() == expected_df.count()

    assert (
        actual_df.exceptAll(expected_df)
        .limit(1).count() == 0
    )

    assert (
        expected_df.exceptAll(actual_df)
        .limit(1).count() == 0
    )

assert spark.table(
    DIMENSIONS["customer"]
).count() == 500

assert spark.table(
    DIMENSIONS["product"]
).count() == 12

assert spark.table(
    DIMENSIONS["warehouse"]
).count() == 6

print("PASS 1: All six dimensions verified")


# CHECK 2: Primary key uniqueness

for name, (df, key, natural_key) in dimension_frames.items():

    actual = spark.table(DIMENSIONS[name])

    assert actual.count() == (
        actual.select(key).distinct().count()
    )

    assert actual.filter(
        F.col(key).isNull()
    ).count() == 0

assert fact.select(
    "cart_key"
).distinct().count() == fact.count()

print("PASS 2: Primary key integrity verified")


# CHECK 3: Fact granularity

assert fact.count() == 2100

assert fact.select(
    "cart_id"
).distinct().count() == 2100

assert fact.filter(
    F.col("cart_key").isNull()
    | F.col("cart_id").isNull()
).count() == 0

print("PASS 3: One fact record per cart")


# CHECK 4: Foreign key referential integrity

for column, parent_table, parent_key in FACT_FOREIGN_KEYS:

    dimension_keys = (
        spark.table(parent_table)
        .select(
            F.col(parent_key).alias(column)
        )
    )

    assert fact.filter(
        F.col(column).isNull()
    ).count() == 0

    orphan_records = fact.join(

        dimension_keys,

        column,

        "left_anti"

    )

    assert orphan_records.count() == 0

print("PASS 4: All six foreign keys verified")


# CHECK 5: No row multiplication in star joins

assert star.count() == 2100

assert star.select(
    "cart_id"
).distinct().count() == 2100

print("PASS 5: No missing or multiplied fact records")


# CHECK 6: Complete Gold payload reconciliation

reconstructed = star.withColumn(

    "payment_method",

    F.when(
        F.col("payment_method_name") == "NOT_ATTEMPTED",
        F.lit(None).cast("string")
    ).otherwise(
        F.col("payment_method_name")
    )

).select(
    *journeys.columns
)

assert (
    reconstructed.exceptAll(journeys)
    .limit(1).count() == 0
)

assert (
    journeys.exceptAll(reconstructed)
    .limit(1).count() == 0
)

print("PASS 6: Original Gold payloads preserved")


# CHECK 7: Revenue and funnel reconciliation

def business_totals(df):

    return df.agg(

        F.count("*").alias("carts"),

        F.sum("checkout_started")
        .alias("checkouts"),

        F.sum("payment_attempted")
        .alias("payment_attempts"),

        F.sum("payment_success")
        .alias("payment_successes"),

        F.sum("purchased").alias("purchases"),

        F.sum("revenue").alias("revenue")

    ).first().asDict()


source_totals = business_totals(journeys)

fact_totals = business_totals(fact)

star_totals = business_totals(star)

assert source_totals == fact_totals

assert source_totals == star_totals

print("PASS 7: Revenue and conversion totals reconciled")


# CHECK 8: Batch and streaming separation

cohorts = {

    row["source_mode"]: row["count"]

    for row in (
        fact.groupBy("source_mode")
        .count()
        .collect()
    )

}

assert cohorts == {

    "batch": 2000,

    "stream": 100

}

print("PASS 8: Batch and streaming cohorts preserved")


# CHECK 9: Declared constraints and Delta storage

warehouse_table_names = [

    table.split(".")[-1]

    for table in DIMENSIONS.values()

] + ["fact_cart_conversion"]

constraints = (

    spark.table(
        "commerceiq.information_schema.table_constraints"
    )

    .filter(
        (F.col("table_schema") == "gold")
        & F.col("table_name").isin(
            warehouse_table_names
        )
    )

)

constraint_counts = {

    row["constraint_type"]: row["count"]

    for row in constraints.groupBy(
        "constraint_type"
    ).count().collect()

}

assert constraint_counts.get(
    "PRIMARY KEY", 0
) == 7

assert constraint_counts.get(
    "FOREIGN KEY", 0
) == 6

for table in (
    list(DIMENSIONS.values())
    + [FACT_TABLE]
):

    detail = spark.sql(
        f"DESCRIBE DETAIL {table}"
    ).first()

    assert detail["format"] == "delta"

print("PASS 9: Thirteen key constraints and Delta storage")


# CHECK 10: Upstream table preservation

protected_versions_after = {

    table: latest_version(table)

    for table in protected_tables

}

assert (
    protected_versions_before
    == protected_versions_after
)

print("PASS 10: All upstream tables preserved")


# ==========================================
# FINAL REPORT
# ==========================================

print("\n" + "=" * 55)

print("COMMERCEIQ PHASE 10 COMPLETED")

print("Dimension tables: 6")

print("Fact tables: 1")

print("Primary key constraints: 7")

print("Foreign key constraints: 6")

print("Historical carts:", cohorts["batch"])

print("Streaming carts:", cohorts["stream"])

print("Total fact records:", fact_totals["carts"])

print("Successful purchases:", fact_totals["purchases"])

print("Total simulated revenue:", fact_totals["revenue"])

print("Duplicate fact records: 0")

print("Orphan foreign keys: 0")

print("Star schema: IMPLEMENTED")

print("Validation: 10/10 PASSED")

print("=" * 55)


# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("SET TIME ZONE 'UTC'")

GOLD = "commerceiq.gold"

STAR_VIEW = f"{GOLD}.vw_cart_conversion_star"

FACT_TABLE = f"{GOLD}.fact_cart_conversion"

ANALYSIS_TABLE = f"{GOLD}.cart_conversion_analysis"

KPI_TABLE = f"{GOLD}.conversion_kpis"

FUNNEL_TABLE = f"{GOLD}.conversion_stage_dropoffs"

REASON_TABLE = f"{GOLD}.conversion_reason_summary"

FACTOR_TABLE = f"{GOLD}.conversion_factor_summary"

OBSERVATION_HOURS = 24

star = spark.table(STAR_VIEW)

protected_tables = [
    f"{GOLD}.{name}"
    for name in [
        "cart_journeys",
        "daily_funnel",
        "product_funnel",
        "dim_customer",
        "dim_product",
        "dim_warehouse",
        "dim_date",
        "dim_channel",
        "dim_payment",
        "fact_cart_conversion"
    ]
]


def latest_version(table):

    return spark.sql(
        f"DESCRIBE HISTORY {table} LIMIT 1"
    ).first()["version"]


protected_versions_before = {
    table: latest_version(table)
    for table in protected_tables
}

assert star.count() == 2100

assert (
    star.select("cart_id")
    .distinct()
    .count() == 2100
)

print("CONVERSION ANALYTICS CONFIGURATION READY")

print("Total customer carts:", star.count())

print("Observation window:", OBSERVATION_HOURS, "hours")

print("Protected upstream tables:", len(protected_tables))

# COMMAND ----------


# ==========================================
# CART CONVERSION CLASSIFICATION ENGINE
# ==========================================

def classify_conversion(df):

    return (

        df

        .withColumn(
            "observation_deadline",

            F.expr(
                f"""
                timestampadd(
                    HOUR,
                    {OBSERVATION_HOURS},
                    cart_created_at
                )
                """
            )
        )

        .withColumn(
            "is_mature",

            F.col("analysis_as_of")
            >= F.col("observation_deadline")
        )

        .withColumn(
            "purchased_within_24h",

            F.when(

                F.col("purchased_at").isNotNull()

                & (
                    F.col("purchased_at")
                    <= F.col("observation_deadline")
                )

                & (
                    F.col("purchased_at")
                    <= F.col("analysis_as_of")
                ),

                F.lit(1)

            ).otherwise(F.lit(0))
        )

        .withColumn(
            "conversion_status",

            F.when(
                F.col("purchased_within_24h") == 1,
                F.lit("PURCHASED_WITHIN_24H")
            )

            .when(
                F.col("purchased_at").isNotNull()
                & (
                    F.col("purchased_at")
                    <= F.col("analysis_as_of")
                ),
                F.lit("PURCHASED_LATE")
            )

            .when(
                F.col("is_mature"),
                F.lit("ABANDONED_24H")
            )

            .otherwise(
                F.lit("PENDING_24H")
            )
        )

    )


print("CART CLASSIFICATION ENGINE READY")


# COMMAND ----------

classification_test = spark.sql("""
    SELECT * FROM VALUES

    (
        'RECENT_PENDING',
        TIMESTAMP'2026-01-01 00:00:00',
        CAST(NULL AS TIMESTAMP),
        TIMESTAMP'2026-01-01 23:59:59',
        'PENDING_24H'
    ),

    (
        'EXACT_DEADLINE',
        TIMESTAMP'2026-01-01 00:00:00',
        CAST(NULL AS TIMESTAMP),
        TIMESTAMP'2026-01-02 00:00:00',
        'ABANDONED_24H'
    ),

    (
        'EARLY_PURCHASE',
        TIMESTAMP'2026-01-01 00:00:00',
        TIMESTAMP'2026-01-01 01:00:00',
        TIMESTAMP'2026-01-02 01:00:00',
        'PURCHASED_WITHIN_24H'
    ),

    (
        'PURCHASE_AT_DEADLINE',
        TIMESTAMP'2026-01-01 00:00:00',
        TIMESTAMP'2026-01-02 00:00:00',
        TIMESTAMP'2026-01-02 01:00:00',
        'PURCHASED_WITHIN_24H'
    ),

    (
        'LATE_PURCHASE',
        TIMESTAMP'2026-01-01 00:00:00',
        TIMESTAMP'2026-01-02 02:00:00',
        TIMESTAMP'2026-01-02 03:00:00',
        'PURCHASED_LATE'
    ),

    (
        'RECENT_PURCHASE',
        TIMESTAMP'2026-01-01 00:00:00',
        TIMESTAMP'2026-01-01 00:30:00',
        TIMESTAMP'2026-01-01 01:00:00',
        'PURCHASED_WITHIN_24H'
    )

    AS tests(
        test_name,
        cart_created_at,
        purchased_at,
        analysis_as_of,
        expected_status
    )
""")

classification_results = classify_conversion(
    classification_test
)

assert classification_results.filter(
    F.col("conversion_status")
    != F.col("expected_status")
).count() == 0

assert classification_results.count() == 6

display(
    classification_results.select(
        "test_name",
        "is_mature",
        "expected_status",
        "conversion_status"
    )
)

print("ALL 6 CLASSIFICATION TESTS PASSED")

# COMMAND ----------


# ==========================================
# CHECK SOURCE TIMESTAMPS
# ==========================================

future_events = spark.table(
    "commerceiq.silver.all_events"
).filter(
    F.col("event_time") > F.current_timestamp()
)

assert future_events.count() == 0

assert star.filter(

    F.col("cart_created_at").isNull()

    | (
        (F.col("purchased") == 1)
        & F.col("purchased_at").isNull()
    )

    | (
        (F.col("purchased") == 0)
        & F.col("purchased_at").isNotNull()
    )

    | (
        F.col("purchased_at")
        < F.col("cart_created_at")
    )

).count() == 0


# ==========================================
# CONVERSION SNAPSHOT
# ==========================================

analysis_df = classify_conversion(

    star.withColumn(
        "analysis_as_of",
        F.current_timestamp()
    )

)


# ==========================================
# 24-HOUR FUNNEL STAGES
# ==========================================

def reached_within_window(timestamp_column):

    return F.when(

        F.col(timestamp_column).isNotNull()

        & (
            F.col(timestamp_column)
            <= F.col("observation_deadline")
        )

        & (
            F.col(timestamp_column)
            <= F.col("analysis_as_of")
        ),

        F.lit(1)

    ).otherwise(F.lit(0))


analysis_df = (

    analysis_df

    .withColumn(
        "checkout_within_24h",
        reached_within_window(
            "checkout_started_at"
        )
    )

    .withColumn(
        "payment_attempt_within_24h",
        reached_within_window(
            "payment_attempted_at"
        )
    )

    .withColumn(
        "payment_success_within_24h",
        reached_within_window(
            "payment_success_at"
        )
    )

)


# ==========================================
# BUSINESS CLASSIFICATION
# ==========================================

analysis_df = (

    analysis_df

    .withColumn(
        "pricing_band",

        F.when(
            F.col("price_change_pct") < 0,
            "Discount"
        )

        .when(
            F.col("price_change_pct") == 0,
            "No Change"
        )

        .when(
            F.col("price_change_pct") <= 10,
            "Moderate Increase"
        )

        .otherwise("High Increase")
    )

    .withColumn(
        "shipping_band",

        F.when(
            F.col("shipping_cost") == 0,
            "Free Shipping"
        )

        .when(
            F.col("shipping_cost") <= 149,
            "Low Shipping"
        )

        .when(
            F.col("shipping_cost") < 299,
            "Medium Shipping"
        )

        .otherwise("High Shipping")
    )

    .withColumn(
        "delivery_band",

        F.when(
            F.col("delivery_days") <= 2,
            "Fast: 1-2 Days"
        )

        .when(
            F.col("delivery_days") <= 5,
            "Standard: 3-5 Days"
        )

        .when(
            F.col("delivery_days") == 6,
            "Slow: 6 Days"
        )

        .otherwise("Very Slow: 7+ Days")
    )

    .withColumn(
        "inventory_band",

        F.when(
            F.col("stock_sufficient"),
            "Sufficient Stock"
        ).otherwise("Insufficient Stock")
    )

    .withColumn(
        "serviceability_band",

        F.when(
            F.col("delivery_serviceable"),
            "Delivery Available"
        ).otherwise("Delivery Unavailable")
    )

)


# ==========================================
# IDENTIFY THE FIRST UNREACHED STAGE
# ==========================================

analysis_df = analysis_df.withColumn(

    "dropoff_stage",

    F.when(

        F.col("conversion_status")
        == "ABANDONED_24H",

        F.when(
            F.col("checkout_within_24h") == 0,
            "Before Checkout"
        )

        .when(
            F.col("payment_attempt_within_24h") == 0,
            "Before Payment"
        )

        .when(
            F.col("payment_success_within_24h") == 0,
            "Payment Completion"
        )

        .otherwise(
            "Order Confirmation"
        )

    )

)


# ==========================================
# RECORDED DROP-OFF REASONS
# ==========================================

analysis_df = analysis_df.withColumn(

    "dropoff_reason",

    F.when(

        F.col("conversion_status")
        == "ABANDONED_24H",

        F.when(

            F.col("recorded_reason").isNotNull()

            & (
                F.length(
                    F.trim("recorded_reason")
                ) > 0
            ),

            F.trim("recorded_reason")

        )

        .when(
            F.col("payment_failed") == 1,
            "Payment Failure"
        )

        .otherwise(
            "Unknown / Not Recorded"
        )

    )

)


# ==========================================
# UNCONVERTED CART VALUE
# ==========================================

analysis_df = analysis_df.withColumn(

    "unconverted_cart_value",

    F.when(

        F.col("conversion_status")
        == "ABANDONED_24H",

        F.col("checkout_total")

    ).otherwise(F.lit(0))

)

print("CONVERSION ANALYSIS DATAFRAME READY")


# COMMAND ----------

def save_analytics_table(df, table):

    short_name = table.split(".")[-1]

    temp_view = f"commerceiq_phase11_{short_name}"

    df.createOrReplaceTempView(temp_view)

    spark.sql(f"""
        CREATE OR REPLACE TABLE {table}

        USING DELTA

        AS SELECT *
        FROM {temp_view}
    """)

    print("READY:", table)


save_analytics_table(
    analysis_df,
    ANALYSIS_TABLE
)

analysis = spark.table(ANALYSIS_TABLE)

assert analysis.count() == 2100

assert analysis.select(
    "analysis_as_of"
).distinct().count() == 1

print("CART CONVERSION ANALYSIS TABLE CREATED")

display(
    analysis.groupBy(
        "source_mode",
        "conversion_status"
    ).count()
    .orderBy(
        "source_mode",
        "conversion_status"
    )
)

# COMMAND ----------


# ==========================================
# REPORTING COHORTS
# ==========================================

def reporting_cohorts(df):

    return (

        df.withColumn(
            "report_cohort",
            F.col("source_mode")
        )

        .unionByName(

            df.withColumn(
                "report_cohort",
                F.lit("ALL")
            )

        )

    )


reporting = reporting_cohorts(analysis)


def count_when(condition):

    return F.sum(
        F.when(condition, 1).otherwise(0)
    )


def safe_percentage(numerator, denominator):

    return F.when(

        F.col(denominator) > 0,

        F.round(

            100.0 * F.col(numerator)
            / F.col(denominator),

            2
        )

    )


# ==========================================
# REUSABLE BUSINESS METRICS
# ==========================================

def build_conversion_metrics(df, groups):

    result = df.groupBy(*groups).agg(

        F.count("*").alias("total_carts"),

        F.sum("purchased")
        .alias("observed_purchases"),

        count_when(
            F.col("is_mature")
        ).alias("mature_carts"),

        count_when(

            F.col("is_mature")

            & (
                F.col("purchased_within_24h") == 1
            )

        ).alias("mature_converted_carts"),

        count_when(

            F.col("conversion_status")
            == "ABANDONED_24H"

        ).alias("abandoned_carts"),

        count_when(

            F.col("conversion_status")
            == "PENDING_24H"

        ).alias("pending_carts"),

        count_when(

            F.col("conversion_status")
            == "PURCHASED_LATE"

        ).alias("late_purchases"),

        F.sum("checkout_started")
        .alias("checkout_started"),

        F.sum("payment_attempted")
        .alias("payment_attempts"),

        F.sum("payment_success")
        .alias("successful_payments"),

        F.sum("payment_failed")
        .alias("failed_payments"),

        F.sum("revenue")
        .alias("total_revenue"),

        F.sum("unconverted_cart_value")
        .alias("unconverted_cart_value"),

        F.max("analysis_as_of")
        .alias("analysis_as_of")

    )

    return (

        result

        .withColumn(
            "missed_24h_carts",

            F.col("mature_carts")
            - F.col("mature_converted_carts")
        )

        .withColumn(
            "observed_conversion_rate",

            safe_percentage(
                "observed_purchases",
                "total_carts"
            )
        )

        .withColumn(
            "conversion_rate_24h",

            safe_percentage(
                "mature_converted_carts",
                "mature_carts"
            )
        )

        .withColumn(
            "non_conversion_rate_24h",

            safe_percentage(
                "missed_24h_carts",
                "mature_carts"
            )
        )

        .withColumn(
            "abandonment_rate",

            safe_percentage(
                "abandoned_carts",
                "mature_carts"
            )
        )

        .withColumn(
            "payment_success_rate",

            safe_percentage(
                "successful_payments",
                "payment_attempts"
            )
        )

        .withColumn(
            "average_order_value",

            F.when(

                F.col("observed_purchases") > 0,

                F.round(

                    F.col("total_revenue")
                    / F.col("observed_purchases"),

                    2
                )
            )
        )

    )


conversion_kpis = build_conversion_metrics(

    reporting,

    ["report_cohort"]

)

save_analytics_table(
    conversion_kpis,
    KPI_TABLE
)

display(
    spark.table(KPI_TABLE)
    .orderBy("report_cohort")
)

print("BUSINESS KPI ENGINE IMPLEMENTED")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     total_carts,
# MAGIC     observed_purchases,
# MAGIC     mature_carts,
# MAGIC     abandoned_carts,
# MAGIC     pending_carts,
# MAGIC     late_purchases,
# MAGIC     observed_conversion_rate,
# MAGIC     conversion_rate_24h,
# MAGIC     abandonment_rate,
# MAGIC     payment_success_rate,
# MAGIC     total_revenue,
# MAGIC     average_order_value,
# MAGIC     unconverted_cart_value
# MAGIC FROM commerceiq.gold.conversion_kpis
# MAGIC WHERE report_cohort = 'ALL';

# COMMAND ----------


# ==========================================
# MATURE COHORT FUNNEL COUNTS
# ==========================================

funnel_wide = reporting.groupBy(
    "report_cohort"
).agg(

    count_when(
        F.col("is_mature")
    ).alias("mature_carts"),

    count_when(

        F.col("is_mature")
        & (F.col("checkout_within_24h") == 1)

    ).alias("checkout_count"),

    count_when(

        F.col("is_mature")
        & (F.col("payment_attempt_within_24h") == 1)

    ).alias("payment_attempt_count"),

    count_when(

        F.col("is_mature")
        & (F.col("payment_success_within_24h") == 1)

    ).alias("payment_success_count"),

    count_when(

        F.col("is_mature")
        & (F.col("purchased_within_24h") == 1)

    ).alias("purchase_count")

)


# ==========================================
# CONVERT TO STAGE-LEVEL ROWS
# ==========================================

funnel_long = funnel_wide.selectExpr(

    "report_cohort",

    "mature_carts",

    """
    stack(

        5,

        1, 'Cart Added', mature_carts,

        2, 'Checkout Started', checkout_count,

        3, 'Payment Attempted', payment_attempt_count,

        4, 'Payment Successful', payment_success_count,

        5, 'Order Confirmed', purchase_count

    ) AS (
        stage_order,
        stage,
        reached_carts
    )
    """

)


funnel_window = (

    Window.partitionBy("report_cohort")

    .orderBy("stage_order")

)


funnel = (

    funnel_long

    .withColumn(
        "previous_stage_carts",

        F.coalesce(

            F.lag("reached_carts")
            .over(funnel_window),

            F.col("mature_carts")

        )
    )

    .withColumn(
        "dropoffs_from_previous",

        F.col("previous_stage_carts")
        - F.col("reached_carts")
    )

    .withColumn(
        "stage_conversion_rate",

        safe_percentage(
            "reached_carts",
            "previous_stage_carts"
        )
    )

    .withColumn(
        "stage_dropoff_rate",

        safe_percentage(
            "dropoffs_from_previous",
            "previous_stage_carts"
        )
    )

    .withColumn(
        "overall_reach_rate",

        safe_percentage(
            "reached_carts",
            "mature_carts"
        )
    )

)


save_analytics_table(
    funnel,
    FUNNEL_TABLE
)

display(
    spark.table(FUNNEL_TABLE)
    .filter(F.col("report_cohort") == "ALL")
    .orderBy("stage_order")
)

print("CONVERSION FUNNEL ANALYSIS COMPLETED")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     stage,
# MAGIC     previous_stage_carts,
# MAGIC     reached_carts,
# MAGIC     dropoffs_from_previous,
# MAGIC     stage_dropoff_rate
# MAGIC FROM commerceiq.gold.conversion_stage_dropoffs
# MAGIC WHERE report_cohort = 'ALL'
# MAGIC AND stage_order > 1
# MAGIC ORDER BY dropoffs_from_previous DESC;

# COMMAND ----------


reason_summary = (

    reporting

    .filter(

        F.col("conversion_status")
        == "ABANDONED_24H"

    )

    .groupBy(
        "report_cohort",
        "dropoff_reason"
    )

    .agg(

        F.count("*")
        .alias("affected_carts"),

        F.sum("unconverted_cart_value")
        .alias("unconverted_cart_value")

    )

)


reason_window = Window.partitionBy(
    "report_cohort"
)

reason_summary = (

    reason_summary

    .withColumn(

        "total_abandoned_carts",

        F.sum("affected_carts")
        .over(reason_window)

    )

    .withColumn(

        "share_of_abandoned_carts",

        safe_percentage(
            "affected_carts",
            "total_abandoned_carts"
        )

    )

)


save_analytics_table(
    reason_summary,
    REASON_TABLE
)

display(

    spark.table(REASON_TABLE)

    .filter(
        F.col("report_cohort") == "ALL"
    )

    .orderBy(
        F.col("affected_carts").desc()
    )

)

print("DROP-OFF REASON ANALYSIS COMPLETED")


# COMMAND ----------


# ==========================================
# BUSINESS FACTOR DEFINITIONS
# ==========================================

FACTORS = {

    "Pricing": "pricing_band",

    "Shipping": "shipping_band",

    "Delivery": "delivery_band",

    "Inventory": "inventory_band",

    "Serviceability": "serviceability_band",

    "Product Category": "product_category",

    "Customer Segment": "customer_segment",

    "Channel": "channel",

    "Warehouse Region": "warehouse_region"

}


# ==========================================
# CONVERT FACTORS INTO LONG FORMAT
# ==========================================

factor_structs = [

    F.struct(

        F.lit(name).alias("factor"),

        F.coalesce(

            F.col(column).cast("string"),

            F.lit("Unknown")

        ).alias("factor_value")

    )

    for name, column in FACTORS.items()

]


factor_input = (

    reporting

    .withColumn(

        "factor_record",

        F.explode(
            F.array(*factor_structs)
        )

    )

    .withColumn(

        "factor",

        F.col("factor_record.factor")

    )

    .withColumn(

        "factor_value",

        F.col("factor_record.factor_value")

    )

    .drop("factor_record")

)


# ==========================================
# AGGREGATE BUSINESS PERFORMANCE
# ==========================================

factor_summary = build_conversion_metrics(

    factor_input,

    [
        "report_cohort",
        "factor",
        "factor_value"
    ]

)


save_analytics_table(
    factor_summary,
    FACTOR_TABLE
)

display(

    spark.table(FACTOR_TABLE)

    .filter(
        F.col("report_cohort") == "ALL"
    )

    .select(

        "factor",

        "factor_value",

        "mature_carts",

        "conversion_rate_24h",

        "abandonment_rate",

        "unconverted_cart_value"

    )

    .orderBy(
        "factor",
        "factor_value"
    )

)

print("ALL NINE BUSINESS FACTORS ANALYZED")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     factor_value AS pricing_category,
# MAGIC     mature_carts,
# MAGIC     mature_converted_carts,
# MAGIC     abandoned_carts,
# MAGIC     conversion_rate_24h,
# MAGIC     abandonment_rate
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE report_cohort = 'ALL'
# MAGIC AND factor = 'Pricing'
# MAGIC ORDER BY conversion_rate_24h DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     factor_value AS shipping_category,
# MAGIC     mature_carts,
# MAGIC     abandoned_carts,
# MAGIC     conversion_rate_24h,
# MAGIC     abandonment_rate,
# MAGIC     unconverted_cart_value
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE report_cohort = 'ALL'
# MAGIC AND factor = 'Shipping'
# MAGIC ORDER BY conversion_rate_24h DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     factor_value AS delivery_category,
# MAGIC     mature_carts,
# MAGIC     abandoned_carts,
# MAGIC     conversion_rate_24h,
# MAGIC     abandonment_rate
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE report_cohort = 'ALL'
# MAGIC AND factor = 'Delivery'
# MAGIC ORDER BY conversion_rate_24h DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     factor,
# MAGIC     factor_value,
# MAGIC     mature_carts,
# MAGIC     mature_converted_carts,
# MAGIC     abandoned_carts,
# MAGIC     conversion_rate_24h
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE report_cohort = 'ALL'
# MAGIC AND factor IN ('Inventory', 'Serviceability')
# MAGIC ORDER BY factor, conversion_rate_24h DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_method_name,
# MAGIC     COUNT(*) AS payment_attempts,
# MAGIC     SUM(payment_success) AS successful_payments,
# MAGIC     SUM(payment_failed) AS failed_payments,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(payment_failed) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS observed_failure_rate
# MAGIC
# MAGIC FROM commerceiq.gold.cart_conversion_analysis
# MAGIC
# MAGIC WHERE payment_attempted = 1
# MAGIC
# MAGIC GROUP BY payment_method_name
# MAGIC
# MAGIC ORDER BY observed_failure_rate DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN price_change_pct >= 20
# MAGIC             THEN 'High Price Increase'
# MAGIC         ELSE 'Normal Pricing'
# MAGIC     END AS pricing_condition,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN shipping_cost >= 299
# MAGIC             THEN 'High Shipping Cost'
# MAGIC         ELSE 'Normal Shipping Cost'
# MAGIC     END AS shipping_condition,
# MAGIC
# MAGIC     COUNT(*) AS mature_carts,
# MAGIC
# MAGIC     SUM(purchased_within_24h)
# MAGIC         AS converted_carts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN conversion_status = 'ABANDONED_24H'
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS abandoned_carts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased_within_24h)
# MAGIC         / COUNT(*),
# MAGIC         2
# MAGIC     ) AS conversion_rate_24h,
# MAGIC
# MAGIC     SUM(unconverted_cart_value)
# MAGIC         AS unconverted_cart_value
# MAGIC
# MAGIC FROM commerceiq.gold.cart_conversion_analysis
# MAGIC
# MAGIC WHERE is_mature = TRUE
# MAGIC
# MAGIC GROUP BY 1, 2
# MAGIC
# MAGIC ORDER BY conversion_rate_24h DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     dropoff_reason,
# MAGIC     affected_carts,
# MAGIC     unconverted_cart_value,
# MAGIC
# MAGIC     ROUND(
# MAGIC         unconverted_cart_value
# MAGIC         / NULLIF(affected_carts, 0),
# MAGIC         2
# MAGIC     ) AS average_unconverted_cart_value
# MAGIC
# MAGIC FROM commerceiq.gold.conversion_reason_summary
# MAGIC
# MAGIC WHERE report_cohort = 'ALL'
# MAGIC
# MAGIC ORDER BY unconverted_cart_value DESC;

# COMMAND ----------


# ==========================================
# PHASE 11 FINAL VALIDATION
# ==========================================

analysis = spark.table(ANALYSIS_TABLE)

kpis = spark.table(KPI_TABLE)

funnel = spark.table(FUNNEL_TABLE)

reasons = spark.table(REASON_TABLE)

factors = spark.table(FACTOR_TABLE)

fact = spark.table(FACT_TABLE)

overall = kpis.filter(
    F.col("report_cohort") == "ALL"
).first().asDict()


# CHECK 1: Complete cart coverage

assert analysis.count() == 2100

assert analysis.select(
    "cart_id"
).distinct().count() == 2100

assert analysis.select(
    "analysis_as_of"
).distinct().count() == 1

assert (
    analysis.select(*star.columns)
    .exceptAll(star)
    .limit(1).count() == 0
)

assert (
    star.exceptAll(
        analysis.select(*star.columns)
    )
    .limit(1).count() == 0
)

print("PASS 1: All customer journeys preserved")


# CHECK 2: Controlled boundary tests

assert classification_results.count() == 6

assert classification_results.filter(

    F.col("conversion_status")
    != F.col("expected_status")

).count() == 0

print("PASS 2: All six classification tests verified")


# CHECK 3: Correct observation window

invalid_status = analysis.filter(

    F.col("analysis_as_of").isNull()

    | F.col("observation_deadline").isNull()

    | F.col("conversion_status").isNull()

    | (
        F.col("cart_created_at")
        > F.col("analysis_as_of")
    )

    | (
        F.col("purchased_at")
        > F.col("analysis_as_of")
    )

    | (
        F.col("observation_deadline")
        != F.expr(
            "timestampadd(HOUR, 24, cart_created_at)"
        )
    )

    | (
        (F.col("conversion_status") == "ABANDONED_24H")
        & (
            (~F.col("is_mature"))
            | (F.col("purchased") == 1)
        )
    )

    | (
        (F.col("conversion_status") == "PENDING_24H")
        & (
            F.col("is_mature")
            | (F.col("purchased") == 1)
        )
    )

)

assert invalid_status.count() == 0

print("PASS 3: Observation window and status verified")


# CHECK 4: KPI reconciliation

assert overall["total_carts"] == 2100

assert overall["total_carts"] == (

    overall["observed_purchases"]

    + overall["abandoned_carts"]

    + overall["pending_carts"]

)

assert overall["mature_carts"] == (

    overall["mature_converted_carts"]

    + overall["abandoned_carts"]

    + overall["late_purchases"]

)

assert overall["missed_24h_carts"] == (

    overall["abandoned_carts"]

    + overall["late_purchases"]

)

assert overall["mature_carts"] >= 2000

print("PASS 4: Conversion and abandonment KPIs reconciled")


# CHECK 5: Reporting cohort reconciliation

cohort_counts = {

    row["report_cohort"]: row["total_carts"]

    for row in kpis.select(
        "report_cohort",
        "total_carts"
    ).collect()

}

assert cohort_counts == {

    "ALL": 2100,

    "batch": 2000,

    "stream": 100

}

cohort_totals = kpis.filter(

    F.col("report_cohort").isin("batch", "stream")

).agg(

    F.sum("observed_purchases").alias("purchases"),

    F.sum("abandoned_carts").alias("abandoned"),

    F.sum("total_revenue").alias("revenue")

).first()

assert cohort_totals["purchases"] == (
    overall["observed_purchases"]
)

assert cohort_totals["abandoned"] == (
    overall["abandoned_carts"]
)

assert cohort_totals["revenue"] == (
    overall["total_revenue"]
)

print("PASS 5: Historical and streaming cohorts reconciled")


# CHECK 6: Funnel stage integrity

assert funnel.count() == 15

assert funnel.filter(

    (F.col("dropoffs_from_previous") < 0)

    | (
        F.col("reached_carts")
        > F.col("previous_stage_carts")
    )

).count() == 0

for row in kpis.collect():

    cohort = row["report_cohort"]

    cohort_funnel = funnel.filter(
        F.col("report_cohort") == cohort
    )

    first_stage = cohort_funnel.filter(
        F.col("stage_order") == 1
    ).first()

    last_stage = cohort_funnel.filter(
        F.col("stage_order") == 5
    ).first()

    drops = cohort_funnel.agg(

        F.sum("dropoffs_from_previous")
        .alias("total_dropoffs")

    ).first()["total_dropoffs"]

    assert first_stage["reached_carts"] == (
        row["mature_carts"]
    )

    assert last_stage["reached_carts"] == (
        row["mature_converted_carts"]
    )

    assert drops == row["missed_24h_carts"]

print("PASS 6: All funnel stages reconciled")


# CHECK 7: Drop-off reason reconciliation

assert analysis.filter(

    (
        F.col("conversion_status")
        == "ABANDONED_24H"
    )

    & (
        F.col("dropoff_reason").isNull()
        | F.col("dropoff_stage").isNull()
    )

).count() == 0

for row in kpis.collect():

    totals = reasons.filter(

        F.col("report_cohort")
        == row["report_cohort"]

    ).agg(

        F.coalesce(
            F.sum("affected_carts"),
            F.lit(0)
        ).alias("affected"),

        F.coalesce(
            F.sum("unconverted_cart_value"),
            F.lit(0)
        ).alias("value")

    ).first()

    assert totals["affected"] == row["abandoned_carts"]

    assert totals["value"] == row["unconverted_cart_value"]

print("PASS 7: Abandonment reasons reconciled")


# CHECK 8: All business factor breakdowns

factor_totals = factors.groupBy(

    "report_cohort",

    "factor"

).agg(

    F.sum("total_carts").alias("carts"),

    F.sum("mature_carts").alias("mature"),

    F.sum("abandoned_carts").alias("abandoned"),

    F.sum("total_revenue").alias("revenue")

).collect()

kpi_by_cohort = {

    row["report_cohort"]: row.asDict()

    for row in kpis.collect()

}

assert len(factor_totals) == 27

for row in factor_totals:

    expected = kpi_by_cohort[
        row["report_cohort"]
    ]

    assert row["carts"] == expected["total_carts"]

    assert row["mature"] == expected["mature_carts"]

    assert row["abandoned"] == expected["abandoned_carts"]

    assert row["revenue"] == expected["total_revenue"]

print("PASS 8: All nine business factors reconciled")


# CHECK 9: Financial reconciliation

actual_financials = fact.agg(

    F.sum("purchased").alias("purchases"),

    F.sum("revenue").alias("revenue")

).first()

assert overall["observed_purchases"] == (
    actual_financials["purchases"]
)

assert overall["total_revenue"] == (
    actual_financials["revenue"]
)

assert analysis.filter(

    F.col("unconverted_cart_value").isNull()

    | (F.col("unconverted_cart_value") < 0)

    | (

        (
            F.col("conversion_status")
            == "ABANDONED_24H"
        )

        & (
            F.col("unconverted_cart_value")
            != F.col("checkout_total")
        )

    )

    | (

        (
            F.col("conversion_status")
            != "ABANDONED_24H"
        )

        & (
            F.col("unconverted_cart_value") != 0
        )

    )

).count() == 0

print("PASS 9: Revenue and cart opportunity verified")


# CHECK 10: Delta storage and upstream preservation

for table in [

    ANALYSIS_TABLE,

    KPI_TABLE,

    FUNNEL_TABLE,

    REASON_TABLE,

    FACTOR_TABLE

]:

    detail = spark.sql(
        f"DESCRIBE DETAIL {table}"
    ).first()

    assert detail["format"] == "delta"

protected_versions_after = {

    table: latest_version(table)

    for table in protected_tables

}

assert (
    protected_versions_before
    == protected_versions_after
)

print("PASS 10: Delta storage and upstream preservation")


# ==========================================
# FINAL BUSINESS REPORT
# ==========================================

print("\n" + "=" * 60)

print("COMMERCEIQ PHASE 11 COMPLETED")

print("Total customer carts:", overall["total_carts"])

print("Mature carts:", overall["mature_carts"])

print("Successful purchases:", overall["observed_purchases"])

print("Abandoned carts:", overall["abandoned_carts"])

print("Pending carts:", overall["pending_carts"])

print("Late purchases:", overall["late_purchases"])

print(
    "Observed conversion rate:",
    overall["observed_conversion_rate"],
    "%"
)

print(
    "24-hour conversion rate:",
    overall["conversion_rate_24h"],
    "%"
)

print(
    "Abandonment rate:",
    overall["abandonment_rate"],
    "%"
)

print("Simulated revenue:", overall["total_revenue"])

print(
    "Unconverted cart value:",
    overall["unconverted_cart_value"]
)

print("Analytical Delta tables: 5")

print("Business factors analyzed: 9")

print("Controlled classification tests: 6/6 PASSED")

print("Final validation: 10/10 PASSED")

print("=" * 60)


# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW
# MAGIC commerceiq.gold.vw_dashboard_daily_trend AS
# MAGIC
# MAGIC WITH reporting AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         source_mode AS report_cohort
# MAGIC
# MAGIC     FROM commerceiq.gold.cart_conversion_analysis
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         'ALL' AS report_cohort
# MAGIC
# MAGIC     FROM commerceiq.gold.cart_conversion_analysis
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     cart_date,
# MAGIC
# MAGIC     report_cohort,
# MAGIC
# MAGIC     COUNT(*) AS total_carts,
# MAGIC
# MAGIC     SUM(purchased) AS observed_purchases,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN is_mature
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS mature_carts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN is_mature
# MAGIC             THEN purchased_within_24h
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS mature_converted_carts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN conversion_status = 'ABANDONED_24H'
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS abandoned_carts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchased)
# MAGIC         / COUNT(*),
# MAGIC         2
# MAGIC     ) AS observed_conversion_rate,
# MAGIC
# MAGIC     ROUND(
# MAGIC
# MAGIC         100.0 * SUM(
# MAGIC             CASE
# MAGIC                 WHEN is_mature
# MAGIC                 THEN purchased_within_24h
# MAGIC                 ELSE 0
# MAGIC             END
# MAGIC         )
# MAGIC
# MAGIC         / NULLIF(
# MAGIC             SUM(
# MAGIC                 CASE WHEN is_mature
# MAGIC                 THEN 1 ELSE 0 END
# MAGIC             ),
# MAGIC             0
# MAGIC         ),
# MAGIC
# MAGIC         2
# MAGIC
# MAGIC     ) AS conversion_rate_24h,
# MAGIC
# MAGIC     SUM(revenue) AS total_revenue,
# MAGIC
# MAGIC     SUM(unconverted_cart_value)
# MAGIC         AS unconverted_cart_value,
# MAGIC
# MAGIC     MAX(analysis_as_of) AS analysis_as_of
# MAGIC
# MAGIC FROM reporting
# MAGIC
# MAGIC GROUP BY
# MAGIC     cart_date,
# MAGIC     report_cohort;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.vw_dashboard_daily_trend
# MAGIC WHERE report_cohort = 'ALL'
# MAGIC ORDER BY cart_date;

# COMMAND ----------

DASHBOARD_SOURCES = [

    "commerceiq.gold.conversion_kpis",

    "commerceiq.gold.conversion_stage_dropoffs",

    "commerceiq.gold.conversion_reason_summary",

    "commerceiq.gold.conversion_factor_summary",

    "commerceiq.gold.cart_conversion_analysis",

    "commerceiq.gold.vw_dashboard_daily_trend"

]

for table in DASHBOARD_SOURCES:

    df = spark.table(table)

    print(
        "READY:",
        table,
        "| Rows:",
        df.count()
    )

print("\nALL DASHBOARD SOURCES READY")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     *
# MAGIC FROM commerceiq.gold.conversion_kpis

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     report_cohort,
# MAGIC     stage_order,
# MAGIC     stage,
# MAGIC     CONCAT(
# MAGIC         CAST(stage_order AS STRING),
# MAGIC         '. ',
# MAGIC         stage
# MAGIC     ) AS stage_label,
# MAGIC     reached_carts,
# MAGIC     previous_stage_carts,
# MAGIC     dropoffs_from_previous,
# MAGIC     stage_conversion_rate,
# MAGIC     stage_dropoff_rate,
# MAGIC     overall_reach_rate
# MAGIC FROM commerceiq.gold.conversion_stage_dropoffs

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_reason_summary

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.vw_dashboard_daily_trend

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE factor = 'Pricing'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE factor = 'Shipping'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE factor = 'Delivery'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE factor = 'Inventory'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE factor = 'Warehouse Region'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE factor = 'Customer Segment'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.gold.conversion_factor_summary
# MAGIC WHERE factor = 'Channel'

# COMMAND ----------

# MAGIC %md
# MAGIC CommerceIQ — E-Commerce Conversion Intelligence
# MAGIC
# MAGIC Data: Synthetic historical and streaming customer journeys.
# MAGIC Observation window: 24 hours from cart creation.
# MAGIC Currency: INR.
# MAGIC Time zone: UTC.
# MAGIC
# MAGIC Streaming ingestion uses triggered Spark Structured
# MAGIC Streaming with Auto Loader.
# MAGIC
# MAGIC Unconverted cart value represents a gross order-value
# MAGIC opportunity, not confirmed lost revenue.
# MAGIC
# MAGIC Dashboard metrics reflect the latest completed
# MAGIC analytics snapshot.

# COMMAND ----------


from pyspark.sql import functions as F

GOLD = "commerceiq.gold"

kpis = spark.table(f"{GOLD}.conversion_kpis")

funnel = spark.table(f"{GOLD}.conversion_stage_dropoffs")

reasons = spark.table(f"{GOLD}.conversion_reason_summary")

factors = spark.table(f"{GOLD}.conversion_factor_summary")

analysis = spark.table(f"{GOLD}.cart_conversion_analysis")

trends = spark.table(f"{GOLD}.vw_dashboard_daily_trend")

expected = {
    "ALL": 2100,
    "batch": 2000,
    "stream": 100
}

rows = kpis.collect()

lookup = {
    row["report_cohort"]: row.asDict()
    for row in rows
}

# CHECK 1: All dashboard sources accessible

for df in [
    kpis, funnel, reasons,
    factors, analysis, trends
]:
    assert len(df.columns) > 0

print("PASS 1: Dashboard sources accessible")


# CHECK 2: Correct cohort counts

assert len(rows) == 3

assert {
    row["report_cohort"]: row["total_carts"]
    for row in rows
} == expected

print("PASS 2: Cohort counts verified")


# CHECK 3: Customer journey integrity

assert analysis.count() == 2100

assert (
    analysis.select("cart_id").distinct().count()
    == 2100
)

print("PASS 3: Unique customer journeys verified")


# CHECK 4: Historical trends reconciliation

for cohort, count in expected.items():

    result = trends.filter(
        F.col("report_cohort") == cohort
    ).agg(
        F.sum("total_carts").alias("carts"),
        F.sum("total_revenue").alias("revenue")
    ).first()

    assert result["carts"] == count

    assert (
        result["revenue"]
        == lookup[cohort]["total_revenue"]
    )

print("PASS 4: Historical trends reconciled")


# CHECK 5: Conversion funnel

assert funnel.count() == 15

for cohort in expected:

    subset = funnel.filter(
        F.col("report_cohort") == cohort
    )

    assert subset.count() == 5

    assert {
        row["stage_order"]
        for row in subset.select("stage_order").collect()
    } == {1, 2, 3, 4, 5}

    assert subset.filter(
        F.col("dropoffs_from_previous") < 0
    ).count() == 0

    first_stage = subset.filter(
        F.col("stage_order") == 1
    ).first()

    last_stage = subset.filter(
        F.col("stage_order") == 5
    ).first()

    assert (
        first_stage["reached_carts"]
        == lookup[cohort]["mature_carts"]
    )

    assert (
        last_stage["reached_carts"]
        == lookup[cohort]["mature_converted_carts"]
    )

print("PASS 5: Conversion funnel verified")


# CHECK 6: Abandonment reasons

for cohort in expected:

    result = reasons.filter(
        F.col("report_cohort") == cohort
    ).agg(
        F.coalesce(
            F.sum("affected_carts"),
            F.lit(0)
        ).alias("affected")
    ).first()

    assert (
        result["affected"]
        == lookup[cohort]["abandoned_carts"]
    )

print("PASS 6: Abandonment reasons reconciled")


# CHECK 7: All nine business factors

required_factors = {
    "Pricing",
    "Shipping",
    "Delivery",
    "Inventory",
    "Serviceability",
    "Product Category",
    "Customer Segment",
    "Channel",
    "Warehouse Region"
}

actual_factors = {
    row["factor"]
    for row in factors.select("factor").distinct().collect()
}

assert actual_factors == required_factors

factor_totals = factors.groupBy(
    "report_cohort", "factor"
).agg(
    F.sum("total_carts").alias("carts")
).collect()

assert len(factor_totals) == 27

for row in factor_totals:

    assert (
        row["carts"]
        == expected[row["report_cohort"]]
    )

print("PASS 7: Business factor analytics verified")


# CHECK 8: Percentage validity

for df in [kpis, factors, trends]:

    for column in [
        "observed_conversion_rate",
        "conversion_rate_24h",
        "abandonment_rate",
        "payment_success_rate"
    ]:

        if column in df.columns:

            assert df.filter(
                F.col(column).isNotNull()
                & (~F.col(column).between(0, 100))
            ).count() == 0

print("PASS 8: Percentage metrics verified")


# CHECK 9: Abandonment classification

assert analysis.filter(
    (F.col("conversion_status") == "ABANDONED_24H")
    & (
        (~F.col("is_mature"))
        | (F.col("purchased") == 1)
    )
).count() == 0

print("PASS 9: Abandonment classification verified")


# CHECK 10: Financial reconciliation

financials = analysis.agg(
    F.sum("revenue").alias("revenue"),
    F.sum("unconverted_cart_value").alias("opportunity"),
    F.sum("purchased").alias("purchases")
).first()

assert financials["revenue"] == lookup["ALL"]["total_revenue"]

assert (
    financials["opportunity"]
    == lookup["ALL"]["unconverted_cart_value"]
)

assert (
    financials["purchases"]
    == lookup["ALL"]["observed_purchases"]
)

print("PASS 10: Financial reconciliation verified")


# FINAL REPORT

print("\n" + "=" * 55)

print("COMMERCEIQ PHASE 12 VALIDATION COMPLETED")

print("Historical carts:", expected["batch"])
print("Streaming carts:", expected["stream"])
print("Combined carts:", expected["ALL"])

print("Successful purchases:", financials["purchases"])

print("Simulated revenue:", financials["revenue"])

print("Unconverted cart value:", financials["opportunity"])

print("Data validation: 10/10 PASSED")

print("=" * 55)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM commerceiq.operations.pipeline_run_log
# MAGIC ORDER BY completed_at DESC;