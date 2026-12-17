# Databricks notebook source

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("SET TIME ZONE 'UTC'")

GOLD = "commerceiq.gold"


def refresh(df, target):

    columns = spark.table(target).columns

    df.select(
        *columns
    ).createOrReplaceTempView("analytics_stage")

    spark.sql(f"""
        INSERT OVERWRITE TABLE {target}
        SELECT * FROM analytics_stage
    """)

    print("REFRESHED:", target)


# ==========================================
# CLASSIFY CUSTOMER CARTS
# ==========================================

analysis = (
    spark.table(
        f"{GOLD}.vw_cart_conversion_star"
    )
    .withColumn(
        "analysis_as_of",
        F.current_timestamp()
    )
    .withColumn(
        "observation_deadline",
        F.expr(
            "timestampadd(HOUR, 24, cart_created_at)"
        )
    )
    .withColumn(
        "is_mature",
        F.col("analysis_as_of")
        >= F.col("observation_deadline")
    )
)


def within_24h(column):

    return F.when(
        F.col(column).isNotNull()
        & (
            F.col(column)
            >= F.col("cart_created_at")
        )
        & (
            F.col(column)
            <= F.col("observation_deadline")
        )
        & (
            F.col(column)
            <= F.col("analysis_as_of")
        ),
        1
    ).otherwise(0)


analysis = (
    analysis
    .withColumn(
        "purchased_within_24h",
        within_24h("purchased_at")
    )
    .withColumn(
        "conversion_status",

        F.when(
            F.col("purchased_within_24h") == 1,
            "PURCHASED_WITHIN_24H"
        )
        .when(
            F.col("purchased_at").isNotNull()
            & (
                F.col("purchased_at")
                <= F.col("analysis_as_of")
            ),
            "PURCHASED_LATE"
        )
        .when(
            F.col("is_mature"),
            "ABANDONED_24H"
        )
        .otherwise("PENDING_24H")
    )
)

for name, timestamp in [
    ("checkout_within_24h", "checkout_started_at"),
    ("payment_attempt_within_24h", "payment_attempted_at"),
    ("payment_success_within_24h", "payment_success_at")
]:

    analysis = analysis.withColumn(
        name,
        within_24h(timestamp)
    )


# ==========================================
# BUSINESS FACTORS
# ==========================================

analysis = (
    analysis

    .withColumn(
        "pricing_band",

        F.when(F.col("price_change_pct") < 0, "Discount")
        .when(F.col("price_change_pct") == 0, "No Change")
        .when(F.col("price_change_pct") <= 10, "Moderate Increase")
        .otherwise("High Increase")
    )

    .withColumn(
        "shipping_band",

        F.when(F.col("shipping_cost") == 0, "Free Shipping")
        .when(F.col("shipping_cost") <= 149, "Low Shipping")
        .when(F.col("shipping_cost") < 299, "Medium Shipping")
        .otherwise("High Shipping")
    )

    .withColumn(
        "delivery_band",

        F.when(F.col("delivery_days") <= 2, "Fast: 1-2 Days")
        .when(F.col("delivery_days") <= 5, "Standard: 3-5 Days")
        .when(F.col("delivery_days") == 6, "Slow: 6 Days")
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

    .withColumn(
        "dropoff_stage",

        F.when(
            F.col("conversion_status") == "ABANDONED_24H",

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
            .otherwise("Order Confirmation")
        )
    )

    .withColumn(
        "dropoff_reason",

        F.when(
            F.col("conversion_status") == "ABANDONED_24H",

            F.when(
                F.col("recorded_reason").isNotNull()
                & (F.length(F.trim("recorded_reason")) > 0),

                F.trim("recorded_reason")
            )
            .when(
                F.col("payment_failed") == 1,
                "Payment Failure"
            )
            .otherwise("Unknown / Not Recorded")
        )
    )

    .withColumn(
        "unconverted_cart_value",

        F.when(
            F.col("conversion_status") == "ABANDONED_24H",
            F.col("checkout_total")
        ).otherwise(0)
    )
)

refresh(
    analysis,
    f"{GOLD}.cart_conversion_analysis"
)

analysis = spark.table(
    f"{GOLD}.cart_conversion_analysis"
)


# ==========================================
# REPORTING COHORTS
# ==========================================

reporting = (
    analysis.withColumn(
        "report_cohort",
        F.col("source_mode")
    )
    .unionByName(
        analysis.withColumn(
            "report_cohort",
            F.lit("ALL")
        )
    )
)


def count_when(condition):

    return F.sum(
        F.when(condition, 1).otherwise(0)
    )


def percentage(numerator, denominator):

    return F.when(
        F.col(denominator) > 0,

        F.round(
            100.0 * F.col(numerator)
            / F.col(denominator),
            2
        )
    )


def status(name):

    return F.col("conversion_status") == name


# ==========================================
# KPI AGGREGATIONS
# ==========================================

def metrics(df, groups):

    result = df.groupBy(*groups).agg(

        F.count("*").alias("total_carts"),

        F.sum("purchased").alias("observed_purchases"),

        count_when(
            F.col("is_mature")
        ).alias("mature_carts"),

        count_when(
            F.col("is_mature")
            & (F.col("purchased_within_24h") == 1)
        ).alias("mature_converted_carts"),

        count_when(
            status("ABANDONED_24H")
        ).alias("abandoned_carts"),

        count_when(
            status("PENDING_24H")
        ).alias("pending_carts"),

        count_when(
            status("PURCHASED_LATE")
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

    result = result.withColumn(
        "missed_24h_carts",

        F.col("mature_carts")
        - F.col("mature_converted_carts")
    )

    for name, numerator, denominator in [

        (
            "observed_conversion_rate",
            "observed_purchases",
            "total_carts"
        ),

        (
            "conversion_rate_24h",
            "mature_converted_carts",
            "mature_carts"
        ),

        (
            "non_conversion_rate_24h",
            "missed_24h_carts",
            "mature_carts"
        ),

        (
            "abandonment_rate",
            "abandoned_carts",
            "mature_carts"
        ),

        (
            "payment_success_rate",
            "successful_payments",
            "payment_attempts"
        )

    ]:

        result = result.withColumn(
            name,
            percentage(numerator, denominator)
        )

    return result.withColumn(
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


refresh(
    metrics(reporting, ["report_cohort"]),
    f"{GOLD}.conversion_kpis"
)


# ==========================================
# CONVERSION FUNNEL
# ==========================================

wide = reporting.groupBy(
    "report_cohort"
).agg(

    count_when(
        F.col("is_mature")
    ).alias("mature_carts"),

    *[
        count_when(
            F.col("is_mature")
            & (F.col(column) == 1)
        ).alias(name)

        for column, name in [
            ("checkout_within_24h", "checkout_count"),
            ("payment_attempt_within_24h", "attempt_count"),
            ("payment_success_within_24h", "success_count"),
            ("purchased_within_24h", "purchase_count")
        ]
    ]
)

funnel = wide.selectExpr(
    "report_cohort",
    "mature_carts",

    """
    stack(
        5,
        1, 'Cart Added', mature_carts,
        2, 'Checkout Started', checkout_count,
        3, 'Payment Attempted', attempt_count,
        4, 'Payment Successful', success_count,
        5, 'Order Confirmed', purchase_count
    ) AS (stage_order, stage, reached_carts)
    """
)

window = Window.partitionBy(
    "report_cohort"
).orderBy("stage_order")

funnel = (
    funnel
    .withColumn(
        "previous_stage_carts",

        F.coalesce(
            F.lag("reached_carts").over(window),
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
        percentage(
            "reached_carts",
            "previous_stage_carts"
        )
    )
    .withColumn(
        "stage_dropoff_rate",
        percentage(
            "dropoffs_from_previous",
            "previous_stage_carts"
        )
    )
    .withColumn(
        "overall_reach_rate",
        percentage(
            "reached_carts",
            "mature_carts"
        )
    )
)

refresh(
    funnel,
    f"{GOLD}.conversion_stage_dropoffs"
)


# ==========================================
# ABANDONMENT REASONS
# ==========================================

reasons = (
    reporting
    .filter(status("ABANDONED_24H"))
    .groupBy(
        "report_cohort",
        "dropoff_reason"
    )
    .agg(
        F.count("*").alias("affected_carts"),

        F.sum("unconverted_cart_value")
        .alias("unconverted_cart_value")
    )
    .withColumn(
        "total_abandoned_carts",

        F.sum("affected_carts").over(
            Window.partitionBy("report_cohort")
        )
    )
    .withColumn(
        "share_of_abandoned_carts",
        percentage(
            "affected_carts",
            "total_abandoned_carts"
        )
    )
)

refresh(
    reasons,
    f"{GOLD}.conversion_reason_summary"
)


# ==========================================
# NINE BUSINESS FACTORS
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

factor_records = [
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
        F.explode(F.array(*factor_records))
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

refresh(
    metrics(
        factor_input,
        ["report_cohort", "factor", "factor_value"]
    ),
    f"{GOLD}.conversion_factor_summary"
)

display(
    spark.table(f"{GOLD}.conversion_kpis")
    .orderBy("report_cohort")
)

print("\nTASK 4: BUSINESS ANALYTICS COMPLETED")
