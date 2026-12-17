# Databricks notebook source

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

GOLD = "commerceiq.gold"

orders = spark.table("commerceiq.silver.orders")

logistics = spark.table("commerceiq.silver.logistics")

pricing = spark.table("commerceiq.silver.pricing")

events = spark.table("commerceiq.silver.all_events")


# ==========================================
# SAFE REFRESH OF EXISTING TABLES
# ==========================================

def refresh(df, target):

    columns = spark.table(target).columns

    df.select(
        *columns
    ).createOrReplaceTempView("warehouse_stage")

    spark.sql(f"""
        INSERT OVERWRITE TABLE {target}
        SELECT * FROM warehouse_stage
    """)

    print("REFRESHED:", target)


# ==========================================
# VERIFY JOURNEY GRANULARITY
# ==========================================

assert events.groupBy(
    "cart_id", "event_type"
).count().filter(
    F.col("count") > 1
).count() == 0

identity_columns = [
    "customer_id", "product_id",
    "warehouse_id", "source_mode",
    "channel", "city", "quantity",
    "currency"
]

assert (
    events.groupBy("cart_id")
    .agg(
        F.countDistinct(
            F.struct(*identity_columns)
        ).alias("variants")
    )
    .filter(F.col("variants") != 1)
    .count() == 0
)

cart_count = events.select(
    "cart_id"
).distinct().count()

for df, event in [
    (orders, "cart_added"),
    (logistics, "delivery_quote"),
    (pricing, "price_updated")
]:

    assert df.filter(
        F.col("event_type") == event
    ).count() == cart_count


# ==========================================
# ORDER SUMMARY
# ==========================================

def flag(event):

    return F.max(
        F.when(
            F.col("event_type") == event, 1
        ).otherwise(0)
    )


def stage_time(event):

    return F.min(
        F.when(
            F.col("event_type") == event,
            F.col("event_time")
        )
    )


def event_value(event, column):

    return F.max(
        F.when(
            F.col("event_type") == event,
            F.col(column)
        )
    )


summary = orders.groupBy("cart_id").agg(

    *[
        F.max(name).alias(name)
        for name in identity_columns
    ],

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

    flag("checkout_started")
    .alias("checkout_started"),

    flag("payment_attempted")
    .alias("payment_attempted"),

    flag("payment_success")
    .alias("payment_success"),

    flag("payment_failed")
    .alias("payment_failed"),

    flag("order_confirmed")
    .alias("purchased"),

    flag("cart_exit")
    .alias("exited"),

    event_value(
        "cart_added", "cart_price"
    ).alias("initial_cart_price"),

    event_value(
        "payment_attempted", "payment_method"
    ).alias("payment_method"),

    event_value(
        "order_confirmed", "order_id"
    ).alias("order_id"),

    F.max(
        F.when(
            F.col("event_type").isin(
                "cart_exit", "payment_failed"
            ),
            F.col("reason")
        )
    ).alias("recorded_reason"),

    F.sum(
        F.when(
            F.col("event_type") == "order_confirmed",
            F.coalesce("order_value", F.lit(0))
        ).otherwise(0)
    ).alias("revenue"),

    F.count("*").alias("order_event_count")

)


# ==========================================
# LOGISTICS AND PRICING
# ==========================================

quotes = logistics.filter(
    F.col("event_type") == "delivery_quote"
).select(
    "cart_id",
    "shipping_cost",
    "delivery_days",
    "stock_available",
    "delivery_serviceable",
    F.col("event_time").alias("delivery_quote_at")
)

shipments = logistics.filter(
    F.col("event_type") == "shipment_created"
).select(
    "cart_id",
    F.col("order_id").alias("shipment_order_id"),
    F.col("event_time").alias("shipment_created_at")
)

prices = pricing.filter(
    F.col("event_type") == "price_updated"
).select(
    "cart_id",
    "cart_price",
    "checkout_price",
    "price_change_pct",
    "demand_score",
    "pricing_reason",
    F.col("event_time").alias("price_quote_at")
)


# ==========================================
# CUSTOMER JOURNEY INTEGRATION
# ==========================================

journeys = (
    summary

    .join(quotes, "cart_id", "left")
    .join(prices, "cart_id", "left")
    .join(shipments, "cart_id", "left")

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
        F.col("checkout_price")
        * F.col("quantity")
        + F.col("shipping_cost")
    )

    .withColumn(
        "price_difference",
        F.col("checkout_price") - F.col("cart_price")
    )

    .withColumn(
        "stock_sufficient",
        F.col("stock_available") >= F.col("quantity")
    )

    .withColumn(
        "journey_outcome",

        F.when(
            F.col("purchased") == 1, "PURCHASED"
        )
        .when(
            F.col("payment_failed") == 1, "PAYMENT_FAILED"
        )
        .when(
            F.col("exited") == 1, "RECORDED_EXIT"
        )
        .otherwise("INCOMPLETE")
    )

    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)

assert journeys.count() == cart_count

assert (
    journeys.select("cart_id").distinct().count()
    == cart_count
)

assert journeys.filter(
    F.col("cart_created_at").isNull()
    | F.col("price_quote_at").isNull()
    | F.col("delivery_quote_at").isNull()
    | F.col("checkout_total").isNull()
    | (
        F.col("initial_cart_price")
        != F.col("cart_price")
    )
    | (
        F.col("purchased") > F.col("payment_success")
    )
    | (
        F.col("payment_success")
        > F.col("payment_attempted")
    )
    | (
        F.col("payment_attempted")
        > F.col("checkout_started")
    )
    | (
        (F.col("purchased") == 1)
        & (
            (F.col("revenue") != F.col("checkout_total"))
            | (~F.col("stock_sufficient"))
            | (~F.col("delivery_serviceable"))
            | F.col("shipment_created_at").isNull()
            | F.col("order_id").isNull()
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
).count() == 0

refresh(journeys, f"{GOLD}.cart_journeys")

journeys = spark.table(f"{GOLD}.cart_journeys")


# ==========================================
# DAILY AND PRODUCT AGGREGATIONS
# ==========================================

def build_funnel(df, groups):

    return (
        df.groupBy(*groups).agg(

            F.count("*").alias("total_carts"),

            *[
                F.sum(name).alias(name)
                for name in [
                    "checkout_started",
                    "payment_attempted",
                    "payment_success",
                    "payment_failed"
                ]
            ],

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
                / F.col("total_carts"), 2
            )
        )

        .withColumn(
            "observed_non_purchase_rate",
            F.round(
                100.0 * F.col("not_purchased_carts")
                / F.col("total_carts"), 2
            )
        )

        .withColumn(
            "average_order_value",

            F.when(
                F.col("purchased_carts") > 0,
                F.round(
                    F.col("total_revenue")
                    / F.col("purchased_carts"), 2
                )
            )
        )
    )


refresh(
    build_funnel(
        journeys, ["cart_date", "source_mode"]
    ),
    f"{GOLD}.daily_funnel"
)

refresh(
    build_funnel(
        journeys, ["product_id", "source_mode"]
    ),
    f"{GOLD}.product_funnel"
)


# ==========================================
# EXPAND THE DATE DIMENSION
# ==========================================

dates = (
    journeys.agg(
        F.min("cart_date").alias("start_date"),
        F.max("cart_date").alias("end_date")
    )
    .select(
        F.explode(
            F.sequence("start_date", "end_date")
        ).alias("calendar_date")
    )
    .withColumn(
        "date_key",
        F.date_format(
            "calendar_date", "yyyyMMdd"
        ).cast("int")
    )
    .withColumn("year", F.year("calendar_date"))
    .withColumn("quarter", F.quarter("calendar_date"))
    .withColumn("month", F.month("calendar_date"))
    .withColumn(
        "month_name",
        F.date_format("calendar_date", "MMMM")
    )
    .withColumn(
        "day_of_month",
        F.dayofmonth("calendar_date")
    )
    .withColumn(
        "day_name",
        F.date_format("calendar_date", "EEEE")
    )
    .withColumn(
        "week_of_year",
        F.weekofyear("calendar_date")
    )
    .withColumn(
        "is_weekend",
        F.dayofweek("calendar_date").isin(1, 7)
    )
)

refresh(dates, f"{GOLD}.dim_date")


# ==========================================
# STAR SCHEMA FACT REFRESH
# ==========================================

fact = journeys.withColumn(
    "payment_method_name",
    F.coalesce(
        F.col("payment_method"),
        F.lit("NOT_ATTEMPTED")
    )
)

lookups = [
    ("customer", "customer_id", "customer_key"),
    ("product", "product_id", "product_key"),
    ("warehouse", "warehouse_id", "warehouse_key"),
    ("channel", "channel", "channel_key"),
    ("payment", "payment_method_name", "payment_key")
]

for dim, natural, key in lookups:

    lookup = spark.table(
        f"{GOLD}.dim_{dim}"
    ).select(natural, key)

    fact = fact.join(
        lookup, natural, "left"
    )

fact = fact.join(

    spark.table(f"{GOLD}.dim_date").select(
        F.col("calendar_date").alias("cart_date"),
        "date_key"
    ),

    "cart_date",

    "left"

)

fact = fact.withColumn(
    "cart_key",
    F.sha2(
        F.concat(
            F.lit("cart:"),
            F.col("cart_id")
        ),
        256
    )
)

keys = [
    "cart_key",
    "customer_key",
    "product_key",
    "warehouse_key",
    "date_key",
    "channel_key",
    "payment_key"
]

assert fact.count() == cart_count

assert fact.select(
    "cart_key"
).distinct().count() == cart_count

for key in keys:

    assert fact.filter(
        F.col(key).isNull()
    ).count() == 0, f"Missing {key}"

refresh(
    fact,
    f"{GOLD}.fact_cart_conversion"
)

assert spark.table(
    f"{GOLD}.vw_cart_conversion_star"
).count() == cart_count

print("Total fact records:", cart_count)

print("\nTASK 3: GOLD WAREHOUSE COMPLETED")
