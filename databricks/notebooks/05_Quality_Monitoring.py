# Databricks notebook source

from functools import reduce

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

GOLD = "commerceiq.gold"

dbutils.widgets.text("run_id", "manual")
dbutils.widgets.text("expected_carts", "")
dbutils.widgets.text("fail_test", "false")

run_id = dbutils.widgets.get("run_id")

expected_carts = dbutils.widgets.get(
    "expected_carts"
).strip()

fail_test = dbutils.widgets.get(
    "fail_test"
).lower() == "true"


# ==========================================
# LOAD PIPELINE RESULTS
# ==========================================

bronze_frames = []

for pipeline in ["orders", "logistics", "pricing"]:

    for mode in ["batch", "stream"]:

        bronze_frames.append(
            spark.table(
                f"commerceiq.bronze.{pipeline}_{mode}"
            ).select(
                "event_id",
                "cart_id",
                "source_mode",
                "ingested_at"
            )
        )

bronze = reduce(
    lambda a, b: a.unionByName(b),
    bronze_frames
)

silver = spark.table(
    "commerceiq.silver.all_events"
)

audit = spark.table(
    "commerceiq.operations.phase8_classified"
)

rejected = spark.table(
    "commerceiq.operations.rejected_events"
)

journeys = spark.table(f"{GOLD}.cart_journeys")

fact = spark.table(f"{GOLD}.fact_cart_conversion")

analysis = spark.table(
    f"{GOLD}.cart_conversion_analysis"
)

kpis = spark.table(f"{GOLD}.conversion_kpis")

funnel = spark.table(
    f"{GOLD}.conversion_stage_dropoffs"
)

reasons = spark.table(
    f"{GOLD}.conversion_reason_summary"
)

factors = spark.table(
    f"{GOLD}.conversion_factor_summary"
)

trends = spark.table(
    f"{GOLD}.vw_dashboard_daily_trend"
)

cart_count = silver.select(
    "cart_id"
).distinct().count()

bronze_count = bronze.count()

silver_count = silver.count()

rejected_count = rejected.count()


# CHECK 1: Bronze and Silver reconciliation

assert bronze_count == audit.count()

assert bronze_count == (
    silver_count + rejected_count
)

assert (
    bronze.select("event_id")
    .exceptAll(
        silver.select("event_id")
        .unionByName(rejected.select("event_id"))
    )
    .limit(1).count() == 0
)

print("PASS 1: Bronze and Silver reconciled")


# CHECK 2: Event deduplication and quarantine

assert silver.select(
    "event_id"
).distinct().count() == silver_count

assert rejected.filter(
    F.col("dq_reason") != "DUPLICATE_EVENT_ID"
).count() == 0

print("PASS 2: No invalid accepted events")


# CHECK 3: Cart granularity

for df in [journeys, fact, analysis]:

    assert df.count() == cart_count

    assert df.select(
        "cart_id"
    ).distinct().count() == cart_count

    assert (
        silver.select("cart_id").distinct()
        .exceptAll(df.select("cart_id"))
        .limit(1).count() == 0
    )

if expected_carts:

    assert cart_count == int(expected_carts)

print("PASS 3: Complete cart coverage")


# CHECK 4: Referential integrity

for dimension in [
    "customer", "product", "warehouse",
    "date", "channel", "payment"
]:

    key = f"{dimension}_key"

    parent = spark.table(
        f"{GOLD}.dim_{dimension}"
    )

    assert parent.count() == (
        parent.select(key).distinct().count()
    )

    assert fact.join(
        parent.select(key),
        key,
        "left_anti"
    ).count() == 0

print("PASS 4: No orphan dimension keys")


# CHECK 5: Financial reconciliation

source = silver.filter(
    F.col("event_type") == "order_confirmed"
).agg(
    F.countDistinct("cart_id").alias("purchases"),
    F.sum("order_value").alias("revenue")
).first()

actual = fact.agg(
    F.sum("purchased").alias("purchases"),
    F.sum("revenue").alias("revenue")
).first()

assert source.asDict() == actual.asDict()

overall = kpis.filter(
    F.col("report_cohort") == "ALL"
).first().asDict()

assert overall["observed_purchases"] == actual["purchases"]

assert overall["total_revenue"] == actual["revenue"]

print("PASS 5: Revenue and purchases reconciled")


# CHECK 6: Conversion status and KPI consistency

assert overall["total_carts"] == cart_count

assert cart_count == (
    overall["observed_purchases"]
    + overall["abandoned_carts"]
    + overall["pending_carts"]
)

assert overall["mature_carts"] == (
    overall["mature_converted_carts"]
    + overall["abandoned_carts"]
    + overall["late_purchases"]
)

assert analysis.filter(
    (F.col("conversion_status") == "ABANDONED_24H")
    & (
        (~F.col("is_mature"))
        | (F.col("purchased") == 1)
    )
).count() == 0

print("PASS 6: Conversion classifications reconciled")


# CHECK 7: Funnel and reasons

kpi_rows = {
    row["report_cohort"]: row.asDict()
    for row in kpis.collect()
}

assert set(kpi_rows) == {"ALL", "batch", "stream"}

assert funnel.count() == 15

for cohort, kpi in kpi_rows.items():

    stages = (
        funnel.filter(
            F.col("report_cohort") == cohort
        )
        .orderBy("stage_order")
        .collect()
    )

    assert len(stages) == 5

    assert stages[0]["reached_carts"] == (
        kpi["mature_carts"]
    )

    assert stages[-1]["reached_carts"] == (
        kpi["mature_converted_carts"]
    )

    assert all(
        row["dropoffs_from_previous"] >= 0
        for row in stages
    )

    assert sum(
        row["dropoffs_from_previous"]
        for row in stages
    ) == kpi["missed_24h_carts"]

    reason_summary = reasons.filter(
        F.col("report_cohort") == cohort
    ).agg(
        F.coalesce(
            F.sum("affected_carts"), F.lit(0)
        ).alias("carts"),

        F.coalesce(
            F.sum("unconverted_cart_value"), F.lit(0)
        ).alias("opportunity")
    ).first()

    assert reason_summary["carts"] == (
        kpi["abandoned_carts"]
    )

    assert reason_summary["opportunity"] == (
        kpi["unconverted_cart_value"]
    )

print("PASS 7: Funnel and abandonment reasons verified")


# CHECK 8: Factor analytics

factor_totals = factors.groupBy(
    "report_cohort", "factor"
).agg(
    F.sum("total_carts").alias("carts"),
    F.sum("total_revenue").alias("revenue")
).collect()

assert len(factor_totals) == 27

for row in factor_totals:

    kpi = kpi_rows[row["report_cohort"]]

    assert row["carts"] == kpi["total_carts"]

    assert row["revenue"] == kpi["total_revenue"]

print("PASS 8: All business factors reconciled")


# CHECK 9: Dashboard source accuracy

for cohort, kpi in kpi_rows.items():

    result = trends.filter(
        F.col("report_cohort") == cohort
    ).agg(
        F.sum("total_carts").alias("carts"),
        F.sum("observed_purchases").alias("purchases"),
        F.sum("total_revenue").alias("revenue")
    ).first()

    assert result["carts"] == kpi["total_carts"]

    assert result["purchases"] == kpi["observed_purchases"]

    assert result["revenue"] == kpi["total_revenue"]

print("PASS 9: Dashboard totals verified")


# CHECK 10: Data freshness

assert analysis.select(
    "analysis_as_of"
).distinct().count() == 1

snapshot = analysis.select(
    "analysis_as_of"
).first()["analysis_as_of"]

latest_ingestion = bronze.agg(
    F.max("ingested_at")
).first()[0]

assert snapshot >= latest_ingestion

for df in [kpis, factors, trends]:

    assert df.filter(
        ~F.col("analysis_as_of").eqNullSafe(
            F.lit(snapshot)
        )
    ).count() == 0

print("PASS 10: Analytics snapshot freshness verified")


# ==========================================
# CONTROLLED FAILURE TEST
# ==========================================

if fail_test:

    raise RuntimeError(
        "COMMERCEIQ CONTROLLED FAILURE TEST"
    )


# ==========================================
# PERSIST EXECUTION MONITORING
# ==========================================

LOG_TABLE = "commerceiq.operations.pipeline_run_log"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {LOG_TABLE} (

        run_id STRING,

        completed_at TIMESTAMP,

        status STRING,

        bronze_events BIGINT,

        silver_events BIGINT,

        rejected_events BIGINT,

        total_carts BIGINT,

        purchases BIGINT,

        revenue BIGINT,

        analytics_snapshot TIMESTAMP

    )
    USING DELTA
""")

report = (
    kpis.filter(
        F.col("report_cohort") == "ALL"
    )
    .select(
        F.lit(run_id).alias("run_id"),

        F.current_timestamp().alias("completed_at"),

        F.lit("SUCCESS").alias("status"),

        F.lit(bronze_count).cast("long")
        .alias("bronze_events"),

        F.lit(silver_count).cast("long")
        .alias("silver_events"),

        F.lit(rejected_count).cast("long")
        .alias("rejected_events"),

        "total_carts",

        F.col("observed_purchases")
        .alias("purchases"),

        F.col("total_revenue")
        .alias("revenue"),

        F.col("analysis_as_of")
        .alias("analytics_snapshot")
    )
)

report.createOrReplaceTempView("run_log_stage")

spark.sql(f"""
    MERGE INTO {LOG_TABLE} AS t

    USING run_log_stage AS s

    ON t.run_id = s.run_id

    WHEN MATCHED THEN UPDATE SET *

    WHEN NOT MATCHED THEN INSERT *
""")

print("\n" + "=" * 55)

print("COMMERCEIQ AUTOMATED WORKFLOW COMPLETED")

print("Run ID:", run_id)

print("Total carts:", cart_count)

print("Successful purchases:", actual["purchases"])

print("Simulated revenue:", actual["revenue"])

print("Bronze events:", bronze_count)

print("Silver events:", silver_count)

print("Rejected events:", rejected_count)

print("Integration validation: 10/10 PASSED")

print("=" * 55)
