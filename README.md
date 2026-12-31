# Enterprise E-commerce Data Engineering Pipeline

A reproducible batch data engineering portfolio project for analytics and data engineering roles. Processes **100,000 synthetic order records** with PySpark, Spark SQL, medallion architecture and quality gates, with a Microsoft Fabric deployment path.

> **Execution status:** the local implementation writes Parquet. The Fabric notebook is a deployment template for managed Delta tables; OneLake, Fabric SQL endpoint, scheduled Data Factory runs and Power BI were not executed or verified in this environment.

## Architecture

```mermaid
flowchart LR
    A[100k raw CSV rows] --> B[Bronze: preserve raw]
    B --> C[Validate and deduplicate]
    C --> S[Silver: typed clean orders]
    C --> Q[Quarantine: invalid and duplicate rows]
    S --> G[Gold: Spark SQL aggregates]
    G --> D[Daily region sales]
    G --> P[Product performance]
    D --> R[SQL reporting]
    P --> R
```

## Local run

Prerequisites: Python 3.12, Java 17 or 21, at least 4 GB available RAM and internet to install PySpark. Tested with Python 3.12.16, PySpark 4.0.1, Java 21.

```bash
python -m venv .venv
source .venv/bin/activate             # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -m src.generate
python -m src.pipeline
python tests/verify_pipeline.py
```

If local Spark cannot resolve your hostname, set `SPARK_LOCAL_IP=127.0.0.1` before starting Spark (PowerShell: `$env:SPARK_LOCAL_IP="127.0.0.1"`). The first run may take a minute or more. Run from the repository root. The delivered archive includes the generated input and actual tested Parquet outputs for inspection. These data files are ignored by Git to avoid large committed data files. Use the generator to reproduce the exact input. The integration test uses an independent Python CSV oracle to compare each Gold group, rejected reasons, and row totals.

## Run results (seed 42)

| Metric | Local result |
|---|---:|
| Bronze source records | 100,000 |
| Silver accepted records | 98,000 |
| Invalid records quarantined | 1,000 |
| Duplicate records quarantined | 1,000 |
| Daily region Gold groups | 1,460 |
| Product Gold groups | 500 |
| Completed-order revenue (synthetic USD) | $16,828,972.50 |
| Row and revenue reconciliation | Passed |

The quality gate checks expected volume, unique non-null raw IDs, clean + quarantine = Bronze, unique Silver order IDs, nonnegative revenue, and Gold totals equal Silver. Quarantine reason counts: 250 missing customer, 250 invalid quantity, 250 invalid price, 250 invalid status, 1,000 duplicates. The numbers are generated data, not business impact.

## SQL analytics

| Query | Business question |
|---|---|
| [Monthly revenue](sql/01_monthly_revenue.sql) | How do monthly sales and order volumes change? |
| [Region performance](sql/02_region_performance.sql) | Which region has higher sales and cancellation/refund rates? |
| [Product ranking](sql/03_product_ranking.sql) | Which products generate the most revenue? |
| [Quality summary](sql/04_quality_summary.sql) | Why were rows quarantined? |

The integration script executes these against the saved Parquet outputs and exports result CSVs under `evidence/`. Gold revenue is recorded in whole cents to avoid floating-point currency errors.

## Repository guide

```
src/generate.py                Reproducible data generator
src/pipeline.py                PySpark transformations, quality gates, SQL, writers
tests/verify_pipeline.py       Independent integration verification and SQL exports
sql/                          Four analytics queries
fabric/run_fabric.ipynb        Fabric deployment notebook template
fabric/DEPLOY.md               OneLake/Delta/SQL endpoint setup
docs/data_dictionary.md        Tables, grain, quality rules, revenue definition
docs/architecture.md           Architecture, tradeoffs, production improvements
docs/resume_bullets.md         Evidence-based resume and interview talking points
evidence/                     Local run metrics, verification and query results
.github/workflows/ci.yml       GitHub Actions integration workflow definition
```

## Microsoft Fabric deployment

Follow [the deployment guide](fabric/DEPLOY.md), attaching a dedicated Lakehouse, uploading the code and source to Files, and executing the included notebook to write managed Delta tables. Its target SQL analytics endpoint and optional orchestration are documented but unverified.

## GitHub setup

Extract this archive. Create a new empty GitHub repository named `enterprise-data-engineering` (public if you want recruiters to view it). In the extracted project folder:

```bash
git init
git add .
git commit -m "Build reproducible PySpark medallion pipeline"
git branch -M main
git remote add origin https://github.com/YOUR-USERNAME/enterprise-data-engineering.git
git push -u origin main
```

Replace YOUR-USERNAME before executing. GitHub Actions will run the integration workflow when enabled; check its actual outcome. Suggested topics: pyspark, data-engineering, medallion-architecture, sql, microsoft-fabric, portfolio.

## Limitations

This is a single-batch synthetic portfolio demonstration, not a production deployment. It uses full refresh rather than incremental CDC and does not guarantee atomic multi-table publication. The architecture guide explains next steps for production hardening. No real customer data or real business results are included.
