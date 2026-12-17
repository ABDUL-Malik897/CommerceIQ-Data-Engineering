import os
import logging

from datetime import datetime, timezone
from threading import Lock
from time import monotonic

from databricks import sql
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware


HOST = os.environ["DATABRICKS_SERVER_HOSTNAME"]
HTTP_PATH = os.environ["DATABRICKS_HTTP_PATH"]

CACHE_TTL = 60

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("commerceiq-api")

app = FastAPI(
    title="CommerceIQ Analytics API",
    version="1.0.0",
    description="Read-only Databricks analytics API"
)

app.add_middleware(
    TrustedHostMiddleware,
    allowed_hosts=["127.0.0.1", "localhost"]
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://127.0.0.1:5173",
        "http://localhost:5173"
    ],
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["Content-Type"]
)

cache_lock = Lock()
cached_snapshot = None
cached_at = 0.0


class SnapshotMismatch(Exception):
    pass


def normalize_timestamp(value):

    if isinstance(value, datetime):

        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)

        return value.astimezone(timezone.utc).isoformat()

    return str(value)


def query_rows(cursor, statement):

    cursor.execute(statement)

    columns = [
        column[0]
        for column in cursor.description
    ]

    return [
        dict(zip(columns, row))
        for row in cursor.fetchall()
    ]


def load_snapshot():

    with sql.connect(
        server_hostname=HOST,
        http_path=HTTP_PATH,
        auth_type="databricks-oauth"
    ) as connection:

        with connection.cursor() as cursor:

            metrics = query_rows(cursor, """
                SELECT
                    report_cohort,
                    total_carts,
                    observed_purchases,
                    mature_carts,
                    mature_converted_carts,
                    abandoned_carts,
                    pending_carts,
                    total_revenue,
                    unconverted_cart_value,
                    analysis_as_of
                FROM commerceiq.gold.conversion_kpis
            """)

            stages = query_rows(cursor, """
                SELECT
                    report_cohort,
                    stage_order,
                    reached_carts
                FROM commerceiq.gold.conversion_stage_dropoffs
                ORDER BY report_cohort, stage_order
            """)

            runs = query_rows(cursor, """
                SELECT
                    run_id,
                    completed_at,
                    status,
                    bronze_events,
                    silver_events,
                    rejected_events,
                    total_carts,
                    purchases,
                    revenue,
                    analytics_snapshot
                FROM commerceiq.operations.pipeline_run_log
                WHERE status = 'SUCCESS'
                ORDER BY completed_at DESC
                LIMIT 10
            """)

    labels = {
        "all": "All journeys",
        "batch": "Historical",
        "stream": "Streaming"
    }

    cohorts = {}

    for row in metrics:

        key = row["report_cohort"].lower()

        if key not in labels:
            continue

        cohort_stages = [
            stage
            for stage in stages
            if stage["report_cohort"].lower() == key
        ]

        cohort_stages.sort(
            key=lambda stage: stage["stage_order"]
        )

        if len(cohort_stages) != 5:
            raise SnapshotMismatch(
                "Expected five funnel stages per cohort."
            )

        cohorts[key] = {
            "label": labels[key],
            "carts": int(row["total_carts"]),
            "purchases": int(row["observed_purchases"]),
            "mature": int(row["mature_carts"]),
            "maturePurchases": int(
                row["mature_converted_carts"]
            ),
            "abandoned": int(row["abandoned_carts"]),
            "pending": int(row["pending_carts"]),
            "revenue": float(row["total_revenue"]),
            "unconvertedValue": float(
                row["unconverted_cart_value"]
            ),
            "stages": [
                int(stage["reached_carts"])
                for stage in cohort_stages
            ]
        }

        current = cohorts[key]

        if current["stages"][0] != current["mature"]:
            raise SnapshotMismatch(
                "Mature cohort and funnel count mismatch."
            )

        if any(
            current["stages"][i] < current["stages"][i + 1]
            for i in range(4)
        ):
            raise SnapshotMismatch(
                "Funnel stage counts are inconsistent."
            )

    if set(cohorts) != {"all", "batch", "stream"}:
        raise SnapshotMismatch(
            "Expected all three business cohorts."
        )

    for field in [
        "carts",
        "purchases",
        "mature",
        "maturePurchases",
        "abandoned",
        "pending",
        "revenue",
        "unconvertedValue"
    ]:

        combined = (
            cohorts["batch"][field]
            + cohorts["stream"][field]
        )

        if abs(combined - cohorts["all"][field]) > 0.01:
            raise SnapshotMismatch(
                f"Cohort reconciliation failed: {field}"
            )

    if not runs:
        raise SnapshotMismatch(
            "No successful pipeline run recorded."
        )

    latest = runs[0]

    if (
        int(latest["total_carts"]) != cohorts["all"]["carts"]
        or int(latest["purchases"]) != cohorts["all"]["purchases"]
        or abs(
            float(latest["revenue"])
            - cohorts["all"]["revenue"]
        ) > 0.01
    ):
        raise SnapshotMismatch(
            "Latest successful run and business metrics differ."
        )

    analysis_values = {
        normalize_timestamp(row["analysis_as_of"])
        for row in metrics
    }

    if len(analysis_values) != 1:
        raise SnapshotMismatch(
            "Business cohorts have different snapshot times."
        )

    analysis_as_of = next(iter(analysis_values))

    if normalize_timestamp(
        latest["analytics_snapshot"]
    ) != analysis_as_of:

        raise SnapshotMismatch(
            "Analytics snapshot does not match the audit log."
        )

    formatted_runs = []

    for run in runs:

        formatted_runs.append({
            "runId": str(run["run_id"]),
            "completedAt": normalize_timestamp(
                run["completed_at"]
            ),
            "status": run["status"],
            "bronzeEvents": int(run["bronze_events"]),
            "silverEvents": int(run["silver_events"]),
            "rejectedEvents": int(run["rejected_events"]),
            "totalCarts": int(run["total_carts"]),
            "purchases": int(run["purchases"]),
            "revenue": float(run["revenue"])
        })

    return {
        "source": "databricks",
        "analysisAsOf": analysis_as_of,
        "retrievedAt": datetime.now(
            timezone.utc
        ).isoformat(),
        "cohorts": cohorts,
        "pipeline": {
            "bronzeEvents": int(latest["bronze_events"]),
            "silverEvents": int(latest["silver_events"]),
            "rejectedEvents": int(latest["rejected_events"])
        },
        "runs": formatted_runs
    }


def get_snapshot():

    global cached_snapshot
    global cached_at

    with cache_lock:

        if (
            cached_snapshot is not None
            and monotonic() - cached_at < CACHE_TTL
        ):
            return cached_snapshot

        try:

            cached_snapshot = load_snapshot()
            cached_at = monotonic()

            logger.info(
                "Verified Databricks snapshot retrieved"
            )

            return cached_snapshot

        except SnapshotMismatch as error:

            logger.warning(
                "Snapshot reconciliation failed: %s",
                str(error)
            )

            raise HTTPException(
                status_code=503,
                detail=(
                    "Analytics snapshot is not reconciled. "
                    "Wait for the pipeline to finish."
                )
            ) from None

        except Exception as error:

            logger.error(
                "Databricks connection failed: %s",
                type(error).__name__
            )

            raise HTTPException(
                status_code=503,
                detail="Databricks data temporarily unavailable."
            ) from None


@app.get("/api/health")
def health():

    return {
        "status": "ok",
        "service": "CommerceIQ API",
        "database": "Databricks",
        "access": "read-only queries",
        "cacheReady": cached_snapshot is not None
    }


@app.get("/api/snapshot")
def snapshot():

    return get_snapshot()


@app.get("/api/metrics")
def business_metrics():

    data = get_snapshot()

    return {
        "source": data["source"],
        "analysisAsOf": data["analysisAsOf"],
        "retrievedAt": data["retrievedAt"],
        "cohorts": data["cohorts"]
    }


@app.get("/api/pipeline")
def pipeline_monitoring():

    data = get_snapshot()

    return {
        "source": data["source"],
        "retrievedAt": data["retrievedAt"],
        "pipeline": data["pipeline"],
        "runs": data["runs"]
    }