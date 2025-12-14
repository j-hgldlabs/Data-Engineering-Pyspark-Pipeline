# Local Spark → PostgreSQL Lakehouse Pipeline

## Overview

This project implements a **local, production-style data engineering pipeline** using Apache Spark (local mode) and PostgreSQL. It follows a **Bronze / Silver / Gold (medallion) architecture** and demonstrates how batch data can be ingested, transformed, and published into an analytics-ready relational store — **without any cloud services or paid tools**.

The project is intentionally designed to mirror real-world data engineering patterns while remaining fully runnable on a single developer machine.

---

## Problem Statement

Many data engineering examples stop at toy scripts or notebooks. This project solves a more realistic problem:

> *How do you reliably ingest raw data, apply structured transformations, enforce schema and ownership, and publish analytics-ready tables — using Spark — in a secure and repeatable way?*

The pipeline answers that by implementing:

* Clear data layering (Bronze → Silver → Gold)
* Explicit schema ownership and access control in PostgreSQL
* Spark-based transformations and JDBC publishing
* Operational debugging and recovery steps typical in real systems

---

## Architecture

```
Raw Source Files (CSV / JSON)
        |
        v
Bronze Layer (Spark)
- Append-only
- Minimal transformation
- Schema-on-read
        |
        v
Silver Layer (Spark)
- Typed columns
- Deduplication
- Data quality rules
        |
        v
Gold Layer (Spark)
- Analytics-ready fact table
- Business-level structure
        |
        v
PostgreSQL (analytics schema)
- fact_orders table
- Read-optimized for analytics
```

Key design principles:

* Spark handles **compute and transformation**
* PostgreSQL handles **serving and analytics access**
* Schema-level permissions enforce least privilege

---

## Tech Stack

* **Language**: Python 3
* **Processing Engine**: Apache Spark (local mode, via PySpark)
* **Database**: PostgreSQL (Homebrew installation)
* **Driver**: PostgreSQL JDBC driver
* **Environment**: Local macOS, VS Code, Python virtual environment

No cloud services, no SaaS tools, no vendor lock-in.

---

## Repository Structure

```
.
├── src/
│   ├── utils/
│   │   └── spark.py                # SparkSession factory
│   └── pipelines/
│       ├── ingest/
│       │   └── ingest_orders_bronze.py
│       ├── transform/
│       │   └── orders_bronze_to_silver.py
│       └── publish/
│           └── publish_fact_orders_to_postgres.py
│
├── data/
│   └── raw/                         # Example input data (not committed)
│
├── lakehouse/                       # Spark-managed bronze/silver/gold outputs
├── .env.example                     # Environment variable template
├── .gitignore
└── README.md
```

---

## Pipeline Stages

### Bronze Layer

**Purpose**: Capture raw data with minimal assumptions.

Characteristics:

* Append-only writes
* No business logic
* Adds ingestion metadata (e.g., ingest date)

This layer preserves the original data as received.

---

### Silver Layer

**Purpose**: Clean and standardize data.

Operations performed:

* Explicit typing
* Column normalization
* Deduplication
* Basic data quality enforcement

Silver tables are safe to build analytics logic on.

---

### Gold Layer

**Purpose**: Provide analytics-ready datasets.

Characteristics:

* Business-level schema
* Fact-style tables
* Designed for querying and reporting

The Gold layer is what downstream users and tools consume.

---

## PostgreSQL Design

* Database: `local_lakehouse`
* Schema: `analytics`
* Table: `fact_orders`

Design choices:

* Dedicated schema for analytics
* Pipeline role (`lakehouse_pipeline`) owns and writes tables
* No write access to `public` schema
* Authentication via `scram-sha-256`

This mirrors how production analytics databases are typically structured.

---

## Running the Pipeline

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Run stages in order:

```bash
python -m src.pipelines.ingest.ingest_orders_bronze
python -m src.pipelines.transform.orders_bronze_to_silver
python -m src.pipelines.publish.publish_fact_orders_to_postgres
```

Verify results:

```sql
SELECT COUNT(*) FROM analytics.fact_orders;
```

---

## Transferability and Reuse

This framework is **fully transferable** to other batch processing jobs.

You can reuse it for:

* Different CSV or JSON datasets
* API-extracted batch data
* Event log backfills
* Finance, e-commerce, IoT, or OSINT-style datasets

What changes between datasets:

* Source ingestion logic (Bronze)
* Transformation rules (Silver)
* Business modeling (Gold)

What stays the same:

* Spark execution model
* Layered architecture
* Publishing pattern to Postgres
* Role-based access control
* Orchestration approach

In practice, teams template this exact structure and replicate it across dozens of pipelines.

---

## Why This Design Scales

* Spark can scale from local mode to cluster execution
* PostgreSQL can be replaced with any JDBC-compatible warehouse
* Additional pipelines slot into the same structure
* Orchestration (Prefect, Dagster, cron) can be added without refactoring

This is the same pattern used in cloud lakehouse platforms — implemented locally.

---

## Learning Outcomes

This project demonstrates:

* Real Spark usage (not notebooks-only)
* JDBC integration pitfalls and solutions
* Schema ownership and permissions
* Debugging production-style failures
* Clean separation of ingestion, transformation, and serving

---

## Next Extensions (Optional)

* Add dbt-core models on top of PostgreSQL
* Add incremental loads and idempotency
* Add data quality checks and row-count reconciliation
* Add orchestration (Prefect or Dagster OSS)
* Add performance tuning (partitioning, broadcast joins)

---

## Summary

This repository is intentionally designed to look and behave like a real data engineering system. It avoids toy shortcuts and instead focuses on transferable skills, production patterns, and operational correctness.

If you understand this pipeline, you understand the core of modern batch data engineering.
