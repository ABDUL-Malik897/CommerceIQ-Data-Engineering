import os
import time
import threading

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware

from app import get_snapshot

app = FastAPI(
    title="CommerceIQ Cloud API",
    docs_url=None,
    redoc_url=None,
    openapi_url=None
)

allowed_hosts = ["localhost", "127.0.0.1"]

external_host = os.getenv("RENDER_EXTERNAL_HOSTNAME")

if external_host:
    allowed_hosts.append(external_host)

app.add_middleware(
    TrustedHostMiddleware,
    allowed_hosts=allowed_hosts
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://abdul-malik897.github.io"],
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"]
)

lock = threading.Lock()

cached_snapshot = None
cache_until = 0
retry_after = 0

@app.get("/")
def root():
    return {
        "service": "CommerceIQ Cloud API",
        "status": "operational"
    }

@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "service": "CommerceIQ Cloud API",
        "authentication": "OAuth M2M"
    }

@app.get("/api/snapshot")
def snapshot():
    global cached_snapshot, cache_until, retry_after

    with lock:
        now = time.monotonic()

        if cached_snapshot is not None and now < cache_until:
            return cached_snapshot

        if now < retry_after:
            raise HTTPException(
                status_code=503,
                detail="Data temporarily unavailable"
            )

        try:
            result = get_snapshot()

            if result.get("source") != "databricks":
                raise ValueError("Unexpected data source")

            cached_snapshot = result
            cache_until = time.monotonic() + 120

            return result

        except Exception as error:
            retry_after = time.monotonic() + 60

            print("Snapshot refresh failed:", type(error).__name__)

            raise HTTPException(
                status_code=503,
                detail="Databricks temporarily unavailable"
            )
