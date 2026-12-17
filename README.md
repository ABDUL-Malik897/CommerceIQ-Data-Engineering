# CommerceIQ — E-Commerce Conversion Intelligence

An end-to-end cloud data engineering and analytics project
for investigating cart-to-purchase conversion drop-offs.

## Live Demonstration

- Application: https://abdul-malik897.github.io/CommerceIQ/
- Cloud API: https://commerceiq-cloud-api.onrender.com/api/health

## Business Problem

E-commerce businesses lose potential revenue when customers
abandon their shopping carts.

CommerceIQ analyzes customer journeys and evaluates how pricing,
discounts, shipping costs, delivery estimates, inventory availability,
payment outcomes, customer segments and sales channels relate to
conversion performance.

## Architecture

```mermaid
flowchart TD
    A[Historical CSV Data] --> D[Batch Ingestion]
    B[Orders Events] --> E[Auto Loader]
    C[Logistics and Pricing Events] --> E
    E --> F[Structured Streaming]
    D --> G[Bronze Delta Tables]
    F --> G
    G --> H[PySpark Silver ETL]
    H --> I[Gold Delta Tables]
    I --> J[Dimensional Warehouse]
    J --> K[Conversion Analytics]
    K --> L[Databricks Dashboard]
    K --> M[FastAPI Backend on Render]
    M --> N[React Application on GitHub Pages]
    O[Lakeflow Jobs] --> G
    O --> H
    O --> I
    O --> K
    O --> P[Quality Monitoring and Email Notifications]
```

## Technology Stack

| Layer | Technology |
|---|---|
| Data ingestion | Auto Loader, CSV, JSON |
| Streaming | Apache Spark Structured Streaming |
| Batch processing | PySpark |
| Storage | Delta Lake, Unity Catalog managed volumes |
| Architecture | Bronze, Silver, Gold |
| Data modeling | Star schema |
| Orchestration | Lakeflow Jobs |
| Analytics | Databricks SQL |
| Backend | Python, FastAPI |
| Authentication | OAuth M2M, restricted SQL scope |
| Frontend | React, TypeScript, Vite, Recharts |
| Deployment | Render, GitHub Pages |
| Monitoring | Pipeline audit tables and email notifications |

## Implemented Pipelines

1. Real-time order event ingestion.
2. Real-time logistics event ingestion.
3. Real-time dynamic pricing event ingestion.
4. Historical batch ingestion.
5. PySpark transformation and data quality validation.
6. Dimensional data warehouse and conversion analytics.
7. Automated pipeline orchestration and monitoring.

The streaming pipelines use incremental file processing with
AvailableNow-triggered micro-batches and persistent checkpoints.

## Verified Project Results

Validation date: December 17, 2026.

| Metric | Result |
|---|---:|
| Historical carts | 2,000 |
| Streaming carts | 110 |
| Total customer journeys | 2,110 |
| Bronze events | 11,169 |
| Silver events | 11,169 |
| Rejected events | 0 |
| Observed purchases | 669 |
| Observed conversion rate | 31.71% |
| Mature carts | 2,100 |
| Mature purchases | 665 |
| Mature conversion rate | 31.67% |
| Abandoned carts | 1,435 |
| Pending carts | 6 |
| Simulated revenue | INR 10,667,495 |
| Unconverted cart value | INR 24,092,940 |

These figures are derived from synthetic e-commerce data.
Unconverted cart value is not guaranteed recoverable revenue.

## Data Quality and Reliability

- Event deduplication and conflict detection.
- Referential integrity validation.
- Quarantine handling.
- Checkpoint-based streaming recovery.
- Batch rerun validation.
- Financial reconciliation.
- Controlled pipeline failure and task repair.
- Pipeline execution monitoring.
- 14/14 final cloud integration checks passed.
- Success and failure email notifications configured.

## Security

The hosted backend uses a dedicated Databricks service principal
with OAuth machine-to-machine authentication and restricted SQL
query scope.

OAuth secrets are supplied through server-side environment
variables and are never embedded in frontend code.

The public API exposes predefined synthetic analytical data.
It does not accept arbitrary SQL or initiate pipeline execution.

## Repository Structure

```text
databricks/notebooks/   Databricks development and orchestration
frontend/             React and TypeScript application
backend/local/        Local interactive OAuth backend
backend/cloud/        Cloud OAuth M2M backend
docs/                 Validation and project documentation
screenshots/          Sanitized project demonstrations
```

## Local Setup

Prerequisites:

- Python 3.12
- Node.js and npm
- Databricks workspace and SQL warehouse
- Appropriate access to the analytical tables

Import the Databricks notebooks into a dedicated workspace.
Review their configuration, initialization and test cells before
execution. The development notebook contains educational setup
and validation steps.

### Backend

```powershell
cd backend/local

py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1

python -m pip install -r requirements.txt

$env:DATABRICKS_SERVER_HOSTNAME = Read-Host "Server hostname"
$env:DATABRICKS_HTTP_PATH = Read-Host "SQL Warehouse HTTP path"

python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

Complete interactive OAuth authentication when prompted.

### Frontend

Open a separate terminal:

```powershell
cd frontend
npm ci
npm run dev -- --host 127.0.0.1
```

Open the local Vite application and use Refresh Databricks.

## Cloud Deployment

The cloud backend runs on Render with the following environment
variables:

- DATABRICKS_SERVER_HOSTNAME
- DATABRICKS_HTTP_PATH
- DATABRICKS_CLIENT_ID
- DATABRICKS_CLIENT_SECRET

The public frontend is built against the hosted API endpoint.
The backend retains a two-minute query cache.

## Limitations

- Educational project using synthetic data.
- Triggered streaming micro-batches, not continuous 24/7 ingestion.
- Free-tier compute, hosting limits and possible cold starts.
- OAuth secret rotation is required at expiry.
- Event simulator demonstrates event generation locally.
- Observed business-factor relationships are not causal findings.
- No custom-domain email mailbox or paid hosting.

## Author

Abdul Malik

B.Tech Computer Science and Engineering

GitHub: https://github.com/ABDUL-Malik897

This is an independent educational portfolio project.
It is not affiliated with any commercial organization.
