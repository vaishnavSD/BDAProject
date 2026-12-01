# Smart Inventory Management System

A Big Data Engineering project that solves real warehouse problems — overstocking, product shortages, delayed stock updates, and poor inventory visibility — using a production-grade data platform.

---

## Table of Contents

- [Problem Statement](#problem-statement)
- [Solution Overview](#solution-overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Data Flow](#data-flow)
- [Project Structure](#project-structure)
- [Datasets](#datasets)
- [Database Schema](#database-schema)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Service URLs](#service-urls)
- [Running Each Layer](#running-each-layer)
  - [1 — Docker Infrastructure](#1--docker-infrastructure)
  - [2 — Load Reference Data](#2--load-reference-data)
  - [3 — Batch Pipeline (Airflow + Spark)](#3--batch-pipeline-airflow--spark)
  - [4 — Streaming Pipeline (Kafka + Spark)](#4--streaming-pipeline-kafka--spark)
  - [5 — API](#5--api)
  - [6 — Dashboard](#6--dashboard)
  - [7 — Kafka Producer Dashboard](#7--kafka-producer-dashboard)
- [Alert System](#alert-system)
- [Configuration Reference](#configuration-reference)
- [Makefile Commands](#makefile-commands)
- [Troubleshooting](#troubleshooting)

---

## Problem Statement

| Problem | Impact |
|---|---|
| Overstocking | Capital tied up, storage costs, product expiry |
| Product shortages | Lost sales, customer dissatisfaction |
| Delayed stock updates | Poor decisions based on stale data |
| Poor inventory visibility | No cross-warehouse view, no early warning |

---

## Solution Overview

The platform addresses each problem with a specific engineering layer:

| Problem | Solution |
|---|---|
| Overstocking | Spark batch job detects products where stock > 2× reorder point daily |
| Product shortages | Spark streaming raises LOW_STOCK / STOCKOUT_RISK alerts in <10 seconds |
| Delayed stock updates | Kafka producers publish events in real time; Spark consumes within 10 s |
| Poor visibility | FastAPI + React dashboard shows unified stock across all warehouses |

---

## Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          DATA SOURCES                                   │
│                                                                         │
│   CSV Files (batch)          Live Events (streaming simulation)         │
│   ├── suppliers.csv          ├── live_orders.csv                        │
│   ├── stores.csv             ├── live_shipments.csv                     │
│   ├── products.csv           └── live_dispatches.csv                    │
│   ├── orders.csv                                                        │
│   ├── shipments.csv          Dashboard Manual Events                    │
│   ├── stock_movements.csv    └── POST /kafka/publish/*                  │
│   ├── historical_sales.csv                                              │
│   └── inventory_demand_stockout_risk.csv                                │
└──────────────┬──────────────────────────────┬──────────────────────────┘
               │                              │
               ▼                              ▼
┌──────────────────────┐         ┌────────────────────────────────────────┐
│   BATCH PIPELINE     │         │         STREAMING PIPELINE             │
│                      │         │                                        │
│  Apache Airflow      │         │   Python Kafka Producers               │
│  (DAG scheduler)     │         │   ├── live_orders_producer.py          │
│       │              │         │   ├── live_shipments_producer.py       │
│       ▼              │         │   └── live_dispatches_producer.py      │
│  SparkSubmitOperator │         │          │                             │
│       │              │         │          ▼                             │
│       ▼              │         │   ┌──────────────────────────┐         │
│  PySpark Batch Jobs  │         │   │     Apache Kafka          │         │
│  ├── load_reference  │         │   │  Topics:                  │         │
│  ├── daily_snapshot  │         │   │  • inventory-live-orders  │         │
│  ├── overstock       │         │   │  • inventory-live-ships   │         │
│  ├── supplier_perf   │         │   │  • inventory-live-dispatch│         │
│  └── turnover        │         │   │  • inventory-dlq          │         │
│       │              │         │   └──────────────┬────────────┘         │
└───────┼──────────────┘         │                  │                     │
        │                        │                  ▼                     │
        │                        │   Spark Structured Streaming           │
        │                        │   ├── stock_level_aggregator.py        │
        │                        │   ├── threshold_alert_detector.py      │
        │                        │   └── shipment_delay_monitor.py        │
        │                        └──────────────────┬────────────────────┘
        │                                           │
        └──────────────────┬────────────────────────┘
                           │
                           ▼
            ┌──────────────────────────────────────────┐
            │              POSTGRESQL                   │
            │                                          │
            │  Reference    : suppliers, stores,        │
            │                 products                  │
            │  Transactional: orders, shipments,        │
            │                 stock_movements           │
            │  Historical   : historical_sales,         │
            │                 inventory_demand_risk     │
            │  Streaming    : stream_live_orders,       │
            │                 stream_live_shipments,    │
            │                 stream_live_dispatches    │
            │  Analytical   : batch_daily_snapshot,     │
            │                 batch_overstock_report,   │
            │                 batch_supplier_perf,      │
            │                 batch_inventory_turnover  │
            │  Alerts       : alerts                    │
            │  Quality      : staging_quarantine        │
            └──────────────────────┬───────────────────┘
                                   │
                                   ▼
                     ┌─────────────────────────┐
                     │        FASTAPI           │
                     │                         │
                     │  REST endpoints         │
                     │  WebSocket /ws/alerts   │
                     │  Kafka Producer API     │
                     │  POST /kafka/publish/*  │
                     └────────────┬────────────┘
                                  │
                     ┌────────────▼────────────┐
                     │    REACT DASHBOARD      │
                     │                         │
                     │  Dashboard   /          │
                     │  Alerts      /alerts    │
                     │  Inventory   /inventory │
                     │  Reports     /reports   │
                     │  Suppliers   /suppliers │
                     │  Producer    /kafka     │
                     └─────────────────────────┘
```

### Batch Pipeline Detail

```
Airflow Scheduler (cron)
       │
       ├── 02:00 daily   → daily_inventory_pipeline DAG
       │                       └─ daily_stock_snapshot.py   (reads stock_movements)
       │                       └─ overstock_detection.py    (reads daily snapshot)
       │
       ├── 04:00 Monday  → weekly_supplier_performance DAG
       │                       └─ supplier_performance.py   (reads orders + shipments)
       │
       └── 05:00 1st/month → monthly_inventory_turnover DAG
                                └─ inventory_turnover.py    (reads historical_sales)
```

### Streaming Pipeline Detail

```
CSV File → KafkaProducer → Kafka Topic → Spark Streaming Job → PostgreSQL

live_orders.csv    → LiveOrdersProducer    → inventory-live-orders     → StockLevelAggregator
                                                                        → ThresholdAlertDetector

live_shipments.csv → LiveShipmentsProducer → inventory-live-shipments  → StockLevelAggregator
                                                                        → ShipmentDelayMonitor

live_dispatches.csv→ LiveDispatchProducer  → inventory-live-dispatches → StockLevelAggregator
                                                                        → ThresholdAlertDetector

Dashboard Form     → POST /kafka/publish/* → (all three topics)        → (all three jobs)
```

---

## Technology Stack

| Technology | Version | Role |
|---|---|---|
| **Python** | 3.11 | Kafka producers, Spark jobs, FastAPI |
| **Apache Kafka** | 7.6 (Confluent) | Event streaming backbone |
| **Apache Spark** | 3.5.1 | Batch + Structured Streaming processing |
| **Apache Airflow** | 2.9.1 | Batch job orchestration |
| **PostgreSQL** | 15 | Operational + analytical data store |
| **FastAPI** | 0.111 | REST API + WebSocket server |
| **React** | 18.3 | Inventory dashboard |
| **Docker Compose** | 3.9 | Full-stack local deployment |
| **Pydantic** | 2.7 | Event schema validation |
| **SQLAlchemy** | 2.0 | Async ORM for FastAPI |
| **Recharts** | 2.12 | Dashboard charts |

### Why each technology

| Technology | Why chosen |
|---|---|
| Kafka | Decouples producers from consumers; absorbs traffic spikes; 7-day retention |
| Spark Streaming | Stateful micro-batch processing with exactly-once semantics via checkpoints |
| Airflow | DAG-based dependency management; retries; visibility into batch job history |
| PostgreSQL | Single source of truth; supports both OLTP queries and analytical aggregates |
| FastAPI | Async; native WebSocket; automatic Swagger docs |
| React | Component model maps cleanly to dashboard widgets |

---

## Data Flow

### Complete Source-to-Destination Map

| Source File | Pipeline | Processing | Destination Table |
|---|---|---|---|
| `reference/suppliers.csv` | Batch (initial load) | Spark dedup + type cast | `suppliers` |
| `reference/stores.csv` | Batch (initial load) | Spark dedup, NULL region | `stores` |
| `reference/products.csv` | Batch (initial load) | Spark dedup, NULL unit_cost | `products` |
| `transactions/orders.csv` | Batch (initial load) | Spark enum filter + quarantine | `orders` |
| `transactions/shipments.csv` | Batch (initial load) | Spark negative-freight quarantine | `shipments` |
| `transactions/stock_movements.csv` | Batch (initial load) | Spark zero-qty quarantine | `stock_movements` |
| `historical/historical_sales.csv` | Batch (initial load) | Spark zero-qty quarantine | `historical_sales` |
| `historical/inventory_demand_stockout_risk.csv` | Batch (initial load) | Spark type cast | `inventory_demand_stockout_risk` |
| `streaming/live_orders.csv` | Streaming | Kafka → Spark → JDBC | `stream_live_orders` |
| `streaming/live_shipments.csv` | Streaming | Kafka → Spark → JDBC | `stream_live_shipments` |
| `streaming/live_dispatches.csv` | Streaming | Kafka → Spark → JDBC | `stream_live_dispatches` |
| `stock_movements` (PostgreSQL) | Batch daily 02:00 | Spark aggregation | `batch_daily_stock_snapshot` |
| `batch_daily_stock_snapshot` | Batch daily 03:00 | Spark overstock calc | `batch_overstock_report` |
| `orders` + `shipments` | Batch weekly Mon | Spark join + rate calc | `batch_supplier_performance` |
| `historical_sales` + snapshot | Batch monthly 1st | Spark turnover ratio | `batch_inventory_turnover` |
| Any threshold breach | Streaming / Batch | Alert row insert | `alerts` |
| Dashboard form | Real-time (manual) | FastAPI → Kafka → Spark | stream tables + alerts |

### Alert Flow

```
Event arrives in Kafka
        │
        ▼
Spark micro-batch (every 10s)
        │
        ├── StockLevelAggregator  ──→  stream_live_* tables
        │
        ├── ThresholdAlertDetector ──→ alerts table
        │       ├── closing_stock == 0         → STOCKOUT_RISK  (CRITICAL)
        │       ├── closing_stock < reorder_pt → LOW_STOCK      (WARNING)
        │       └── closing_stock > 5× reorder → OVERSTOCK      (INFO)
        │
        └── ShipmentDelayMonitor ──→ alerts table
                ├── status == DELAYED          → SHIPMENT_DELAY (WARNING)
                ├── delay_days > 7             → SUPPLIER_DELAY (CRITICAL)
                └── EMERGENCY_REPLENISH        → LOW_STOCK      (CRITICAL)

alerts table
        │
        ▼
FastAPI WebSocket /alerts/ws/alerts  (polls every 5s)
        │
        ▼
React Dashboard → AlertsBanner + Alerts page  (live push, no refresh needed)
```

---

## Project Structure

```
smart-inventory-system/
│
├── .env.example                        # Environment variable template
├── .gitignore
├── Makefile                            # One-command shortcuts
├── README.md
│
├── config/
│   ├── settings.py                     # Shared DBConfig, KafkaConfig, SparkConfig
│   └── __init__.py
│
├── data/
│   ├── generate_datasets.py            # Generates all 11 synthetic CSV files
│   ├── analyse_datasets.py             # Profiles every CSV (nulls, dupes, FK checks)
│   └── raw/
│       ├── reference/                  # suppliers, stores, products
│       ├── transactions/               # orders, shipments, stock_movements
│       ├── historical/                 # historical_sales, inventory_demand_risk
│       └── streaming/                  # live_orders, live_shipments, live_dispatches
│
├── data-ingestion/
│   ├── producers/
│   │   ├── base_producer.py            # Shared: retry, DLQ, delivery callbacks, stats
│   │   ├── live_orders_producer.py     # Replays live_orders.csv → Kafka
│   │   ├── live_shipments_producer.py  # Replays live_shipments.csv → Kafka
│   │   ├── live_dispatches_producer.py # Replays live_dispatches.csv → Kafka
│   │   ├── run_all_producers.py        # Launches all three producers in parallel threads
│   │   └── consumer_verify.py          # CLI tool to read and print Kafka messages
│   ├── schemas/
│   │   └── events.py                   # Pydantic: LiveOrderEvent, LiveShipmentEvent,
│   │                                   #           LiveDispatchEvent, DLQEvent
│   └── requirements.txt
│
├── database/
│   ├── migrations/
│   │   ├── 000_run_all_migrations.sql  # Master runner
│   │   ├── 001_create_suppliers.sql
│   │   ├── 002_create_stores.sql
│   │   ├── 003_create_products.sql
│   │   ├── 004_create_orders.sql
│   │   ├── 005_create_shipments.sql
│   │   ├── 006_create_stock_movements.sql
│   │   ├── 007_create_historical_sales.sql
│   │   ├── 008_create_inventory_demand_stockout_risk.sql
│   │   ├── 009_create_streaming_tables.sql
│   │   ├── 010_create_analytical_tables.sql
│   │   └── 011_create_quarantine_table.sql
│   └── seeds/
│       └── sample_products.sql         # Verification queries post-load
│
├── batch/
│   ├── jobs/
│   │   ├── load_reference_data.py      # Job 0: CSV → PostgreSQL (all 8 datasets)
│   │   ├── daily_stock_snapshot.py     # Job 1: stock_movements → daily snapshot
│   │   ├── overstock_detection.py      # Job 2: snapshot → overstock report
│   │   ├── supplier_performance.py     # Job 3: orders+shipments → supplier KPIs
│   │   └── inventory_turnover.py       # Job 4: historical_sales → turnover ratios
│   ├── utils/
│   │   ├── spark_session.py            # Batch SparkSession factory
│   │   └── jdbc_helpers.py             # read_table, read_query, append, upsert, delete-then-insert
│   ├── submit_batch_jobs.sh            # Manual spark-submit inside Docker
│   └── requirements.txt
│
├── orchestration/
│   └── dags/
│       ├── dag_initial_data_load.py    # @once — loads all CSVs
│       ├── dag_daily_inventory.py      # 02:00 daily — snapshot + overstock
│       ├── dag_supplier_report.py      # 04:00 Monday — supplier performance
│       └── dag_monthly_turnover.py     # 05:00 1st — inventory turnover
│
├── streaming/
│   ├── jobs/
│   │   ├── stock_level_aggregator.py   # Job 1: writes stream_live_* tables
│   │   ├── threshold_alert_detector.py # Job 2: writes alerts (stock thresholds)
│   │   └── shipment_delay_monitor.py   # Job 3: writes alerts (shipment delays)
│   ├── utils/
│   │   ├── spark_session.py            # Streaming SparkSession factory
│   │   ├── kafka_reader.py             # Kafka → typed Spark DataFrames (explicit schemas)
│   │   └── db_writer.py                # foreachBatch JDBC writer with dedup
│   ├── run_streaming.py                # Local process launcher (dev mode)
│   ├── submit_jobs.sh                  # spark-submit inside Docker
│   └── requirements.txt
│
├── api/
│   ├── app/
│   │   ├── main.py                     # FastAPI app + CORS + lifespan (Kafka init/close)
│   │   ├── db.py                       # Async SQLAlchemy engine + get_db dependency
│   │   ├── models/inventory.py         # 9 ORM models
│   │   ├── schemas/responses.py        # 10 Pydantic response schemas
│   │   ├── services/inventory_service.py # All DB query functions
│   │   └── routers/
│   │       ├── products.py             # GET /products/
│   │       ├── inventory.py            # GET /inventory/
│   │       ├── alerts.py               # GET + PATCH /alerts/ + WS /alerts/ws/alerts
│   │       ├── reports.py              # GET /reports/
│   │       └── kafka_producer.py       # POST /kafka/publish/* + GET /kafka/status
│   ├── tests/test_api.py               # 6 async pytest tests
│   ├── Dockerfile
│   └── requirements.txt
│
├── dashboard/
│   ├── src/
│   │   ├── App.jsx                     # Router + single WS connection
│   │   ├── index.js
│   │   ├── pages/
│   │   │   ├── Dashboard.jsx           # KPI cards + stock table + charts
│   │   │   ├── AlertsPage.jsx          # Paginated alerts + live banner + resolve
│   │   │   ├── InventoryPage.jsx       # Stock snapshots with filters
│   │   │   ├── ReportsPage.jsx         # Overstock / Turnover / Supplier tabs
│   │   │   ├── SuppliersPage.jsx       # Supplier cards + performance table
│   │   │   └── KafkaProducerPage.jsx   # ← NEW: manual Kafka event publisher
│   │   ├── components/
│   │   │   ├── Navbar.jsx              # Nav + alert badge + WS status + Producer link
│   │   │   ├── StatCard.jsx            # KPI card
│   │   │   ├── AlertsBanner.jsx        # Live alert strip (severity-coloured)
│   │   │   ├── StockLevelTable.jsx     # Sortable/filterable stock table
│   │   │   ├── ReportSummary.jsx       # Recharts bar chart
│   │   │   └── SupplierView.jsx        # Supplier performance table
│   │   ├── hooks/
│   │   │   ├── useWebSocket.js         # WS connection, auto-reconnect, dedup
│   │   │   └── useInventory.js         # useSummary, useStockSnapshot, useAlerts, useOverstock
│   │   └── services/api.js             # All Axios calls incl. Kafka publish endpoints
│   ├── public/index.html
│   ├── package.json
│   ├── Dockerfile                      # Multi-stage: node build + nginx serve
│   └── nginx.conf                      # SPA routing + API + WS proxy
│
└── docker/
    ├── docker-compose.yml              # Full 11-service stack
    ├── spark/
    │   ├── Dockerfile                  # bitnami/spark + PostgreSQL JDBC jar
    │   └── requirements.txt
    ├── airflow/
    │   └── Dockerfile                  # apache/airflow + Spark provider + Java
    └── postgres-init/
        ├── 01_create_databases.sh      # Creates smart_inventory + airflow_db
        └── 02_run_migrations.sh        # Runs all 11 SQL migrations on first boot
```

---

## Datasets

Eleven CSV files are generated by `data/generate_datasets.py`. All foreign keys were verified — zero orphan values across all 22 FK relationships.

| File | Category | Rows | Key Quality Issues |
|---|---|---|---|
| `suppliers.csv` | Reference | 22 (20 unique) | 2 duplicate rows |
| `stores.csv` | Reference | 15 | 1 NULL region |
| `products.csv` | Reference | 100 | 3 NULL unit_cost |
| `orders.csv` | Transactions | 502 (500 unique) | 5 invalid status, 2 duplicates |
| `shipments.csv` | Transactions | 205 | 2 negative freight_cost |
| `stock_movements.csv` | Transactions | 1,000 | 4 NULL store_id, 3 zero quantity |
| `historical_sales.csv` | Historical | 1,500 | 10 zero quantity_sold |
| `inventory_demand_stockout_risk.csv` | Historical | 272 | 5 NULL days_of_stock_remaining |
| `live_orders.csv` | Streaming | 200 | Clean |
| `live_shipments.csv` | Streaming | 150 | Clean |
| `live_dispatches.csv` | Streaming | 120 | 8 same from/to store (rejected to DLQ) |

All rejected rows go to `staging_quarantine` with the original row stored as JSONB.

---

## Database Schema

15 tables across 6 categories:

```
Reference (3)      suppliers · stores · products
Transactional (3)  orders · shipments · stock_movements
Historical (2)     historical_sales · inventory_demand_stockout_risk
Streaming (3)      stream_live_orders · stream_live_shipments · stream_live_dispatches
Analytical (5)     batch_daily_stock_snapshot · batch_overstock_report ·
                   batch_supplier_performance · batch_inventory_turnover · alerts
Quality (1)        staging_quarantine
```

**Key join columns**

| Column | Present in |
|---|---|
| `product_id` | 9 of 15 tables |
| `store_id` | 9 of 15 tables |
| `supplier_id` | suppliers, products, orders, shipments, live_orders, supplier_performance |
| `order_id` | orders, shipments |
| `shipment_id` | shipments, stream_live_shipments |

---

## Prerequisites

| Tool | Version | Required for |
|---|---|---|
| Docker Desktop | 24+ | Running the full stack |
| Docker Compose | V2 plugin | `docker compose` command |
| Python | 3.10–3.11 | Kafka producers, local dev |
| Node.js | 18+ | Dashboard (outside Docker) |
| GNU Make | any | Optional Makefile shortcuts |

Minimum RAM: **8 GB** (12 GB recommended — Kafka + Spark + Airflow + PostgreSQL + API all run together).

---

## Quick Start

```bash
# 1. Clone
git clone <repo-url>
cd BigDataProject

# 2. Environment file
cp .env.example .env        # Linux/macOS
# Windows PowerShell:
Copy-Item .env.example .env

# 3. Start the full stack
docker compose -f docker/docker-compose.yml up -d --build

# 4. Wait ~90 seconds, then verify all containers are healthy
docker compose -f docker/docker-compose.yml ps

# 5. Generate datasets
python data/generate_datasets.py

# 6. Load all CSVs into PostgreSQL (via Spark)
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/batch/submit_batch_jobs.sh load_reference --mode full

# 7. Start Spark streaming jobs
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/streaming/submit_jobs.sh all

# 8. Start Kafka producers (from host, in a new terminal)
pip install -r data-ingestion/requirements.txt
python data-ingestion/producers/run_all_producers.py

# 9. Open the dashboard
# http://localhost:3000
```

---

## Service URLs

| Service | URL | Credentials |
|---|---|---|
| **React Dashboard** | http://localhost:3000 | — |
| **Kafka Producer Page** | http://localhost:3000/kafka | — |
| **FastAPI** | http://localhost:8000 | — |
| **Swagger UI** | http://localhost:8000/docs | — |
| **Airflow** | http://localhost:8085 | admin / admin |
| **Kafka UI** | http://localhost:8080 | — |
| **Spark Master UI** | http://localhost:8081 | — |
| **Spark Worker UI** | http://localhost:8082 | — |
| **PostgreSQL** | localhost:5432 | inventory / inventory |

---

## Running Each Layer

### 1 — Docker Infrastructure

```bash
# Start everything
docker compose -f docker/docker-compose.yml up -d --build

# Stop (keeps volumes/data)
docker compose -f docker/docker-compose.yml down

# Full reset — DELETES ALL DATA
docker compose -f docker/docker-compose.yml down -v
```

On first boot, PostgreSQL automatically:
1. Creates `smart_inventory` and `airflow_db` databases (`01_create_databases.sh`)
2. Runs all 11 schema migrations (`02_run_migrations.sh`)

### 2 — Load Reference Data

Loads all 8 non-streaming CSVs into PostgreSQL. Run once after first boot.

```bash
# Via Docker (Spark inside container)
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/batch/submit_batch_jobs.sh load_reference --mode full

# Or trigger the Airflow DAG:
# http://localhost:8085 → initial_data_load → Trigger DAG
```

### 3 — Batch Pipeline (Airflow + Spark)

#### Manual submission

```bash
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/batch/submit_batch_jobs.sh daily_snapshot

docker exec -it inventory_spark_master bash \
  /opt/spark-apps/batch/submit_batch_jobs.sh overstock

docker exec -it inventory_spark_master bash \
  /opt/spark-apps/batch/submit_batch_jobs.sh supplier_perf \
  --start 2024-01-01 --end 2024-12-31

docker exec -it inventory_spark_master bash \
  /opt/spark-apps/batch/submit_batch_jobs.sh turnover --month 2024-12
```

#### Via Airflow DAGs

Open http://localhost:8085, unpause the desired DAG, and click **Trigger DAG**.

| DAG | Schedule | Jobs |
|---|---|---|
| `initial_data_load` | Manual | load_reference_data |
| `daily_inventory_pipeline` | 02:00 UTC daily | daily_stock_snapshot → overstock_detection |
| `weekly_supplier_performance` | 04:00 UTC Monday | supplier_performance |
| `monthly_inventory_turnover` | 05:00 UTC 1st | inventory_turnover |

### 4 — Streaming Pipeline (Kafka + Spark)

**Step 1: Start Spark streaming jobs** (keep these running)

```bash
# All three jobs at once
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/streaming/submit_jobs.sh all

# Or individually
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/streaming/submit_jobs.sh stock_aggregator
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/streaming/submit_jobs.sh threshold_detector
docker exec -it inventory_spark_master bash \
  /opt/spark-apps/streaming/submit_jobs.sh shipment_monitor
```

**Step 2: Start CSV producers** (host machine, new terminal)

```bash
# Install dependencies
pip install -r data-ingestion/requirements.txt

# Run all three producers in parallel threads
python data-ingestion/producers/run_all_producers.py

# Or run individually
python data-ingestion/producers/live_orders_producer.py
python data-ingestion/producers/live_shipments_producer.py
python data-ingestion/producers/live_dispatches_producer.py
```

**Step 3: Verify messages in Kafka**

```bash
# CLI consumer
python data-ingestion/producers/consumer_verify.py --max 20

# Or open Kafka UI: http://localhost:8080
```

### 5 — API

```bash
# Run via Docker (already included in docker-compose.yml)
# Access at http://localhost:8000/docs

# Or run locally (requires PostgreSQL reachable at localhost:5432)
pip install -r api/requirements.txt
uvicorn api.app.main:app --host 0.0.0.0 --port 8000 --reload

# Run tests
pytest api/tests/ -v
```

### 6 — Dashboard

```bash
# Via Docker (already included in docker-compose.yml)
# Access at http://localhost:3000

# Or run locally
cd dashboard
npm install --legacy-peer-deps
npm start          # → http://localhost:3000
npm run build      # Production build
```

### 7 — Kafka Producer Dashboard

The **Producer** page at http://localhost:3000/kafka lets you publish live events to Kafka without running the CSV producers.

**How to use it:**

1. Open http://localhost:3000/kafka
2. Check the **Broker Connected** indicator at the top right — it turns green when Kafka is reachable
3. See the five topic cards showing partition counts
4. Choose a tab: **Order Event**, **Shipment Update**, or **Dispatch Event**
5. Fill in the form fields:
   - Order: product ID, store, supplier, quantity, price
   - Shipment: set status to **DELAYED** to trigger a live alert
   - Dispatch: set reason to **EMERGENCY_REPLENISH** to trigger a CRITICAL alert
6. Click **Publish to Kafka**
7. The event log panel on the right shows each published event with partition and offset
8. Switch to the **Alerts** page — the alert should appear within ~10 seconds (one Spark trigger interval)

**What happens internally:**

```
Dashboard form submit
  → POST /kafka/publish/order  (FastAPI)
  → kafka_producer.py validates payload
  → KafkaProducer.send(topic, value=JSON)
  → inventory-live-orders topic
  → Spark ThresholdAlertDetector (10s trigger)
  → alerts table in PostgreSQL
  → FastAPI WebSocket polls (5s)
  → AlertsBanner in React (live push)
```

---

## Alert System

Alerts are written by both streaming and batch jobs into a single `alerts` table. FastAPI WebSocket polls it every 5 seconds and pushes new rows to all connected dashboard clients.

| Alert Type | Source | Trigger | Severity |
|---|---|---|---|
| `STOCKOUT_RISK` | Streaming + Batch | closing_stock = 0 | CRITICAL |
| `LOW_STOCK` | Streaming + Batch | stock < reorder_point | WARNING |
| `OVERSTOCK` | Streaming + Batch | stock > 5× reorder_point | INFO/WARNING |
| `SHIPMENT_DELAY` | Streaming | shipment_status = DELAYED | WARNING |
| `SUPPLIER_DELAY` | Streaming + Batch | on_time_rate < 70% or delay_days > 7 | WARNING/CRITICAL |
| `REORDER_TRIGGERED` | Batch | Stock crosses reorder threshold | INFO |

---

## Configuration Reference

Copy `.env.example` to `.env` before running.

| Variable | Default | Notes |
|---|---|---|
| `POSTGRES_HOST` | `localhost` | Use `postgres` inside Docker |
| `POSTGRES_PORT` | `5432` | |
| `POSTGRES_DB` | `smart_inventory` | |
| `POSTGRES_USER` | `inventory` | |
| `POSTGRES_PASSWORD` | `inventory` | Change for any shared environment |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Use `kafka:29092` inside Docker |
| `KAFKA_TOPIC_LIVE_ORDERS` | `inventory-live-orders` | |
| `KAFKA_TOPIC_LIVE_SHIPMENTS` | `inventory-live-shipments` | |
| `KAFKA_TOPIC_LIVE_DISPATCHES` | `inventory-live-dispatches` | |
| `SPARK_MASTER_URL` | `spark://localhost:7077` | Use `spark://spark-master:7077` inside Docker |
| `SPARK_CHECKPOINT_DIR` | `/opt/spark-checkpoints` | Persisted in Docker named volume |
| `PRODUCER_DELAY_SECONDS` | `0.5` | Seconds between CSV rows published |
| `PRODUCER_LOOP` | `FALSE` | Set `TRUE` to replay CSV files continuously |

---

## Makefile Commands

```bash
make up                # Build and start all Docker services
make down              # Stop containers (keep data volumes)
make destroy           # Stop containers AND delete all volumes

make produce           # Run all three CSV Kafka producers
make verify            # Consume and print 10 Kafka messages

make stream-submit     # Submit all 3 Spark streaming jobs to Docker cluster
make stream-stock      # Submit stock aggregator only
make stream-alerts     # Submit threshold detector only
make stream-shipments  # Submit shipment monitor only

make batch-load        # Load all CSVs into PostgreSQL
make batch-snapshot    # Run daily stock snapshot
make batch-overstock   # Run overstock detection
make batch-supplier    # Run supplier performance report
make batch-turnover    # Run inventory turnover report
make batch-all-daily   # Reference load + snapshot + overstock

make api-dev           # Run FastAPI locally with hot reload
make api-test          # Run pytest tests

make dashboard-install # npm install in dashboard/
make dashboard-dev     # Run React dev server locally
make dashboard-build   # Production build

make kafka-topics      # List Kafka topics via Docker exec
make ps                # Show Docker container status
make logs              # Follow logs for all services
```

---

## Troubleshooting

**Kafka broker shows offline in the Producer page**
- Confirm `docker compose ps` shows `inventory_kafka` as healthy
- Check the `KAFKA_BOOTSTRAP_SERVERS` value in `.env` — use `localhost:9092` on host, `kafka:29092` inside Docker containers

**Spark job fails with JDBC connection refused**
- Confirm PostgreSQL is healthy: `docker compose logs postgres`
- Confirm `smart_inventory` database exists and migrations ran: connect via `psql -h localhost -U inventory -d smart_inventory`

**Airflow DAG not visible**
- Check the DAG file landed in `orchestration/dags/` which is mounted into the Airflow container
- Scheduler may take up to 30 seconds to pick up new files (`DAG_DIR_LIST_INTERVAL=30`)
- Check scheduler logs: `docker compose logs airflow-scheduler`

**Dashboard shows no data**
- The initial data load must run before any data appears. Run `make batch-load` or trigger `initial_data_load` DAG.
- Batch report tables populate only after the respective batch jobs run.
- Streaming tables populate only after both Spark streaming jobs and Kafka producers are running.

**Alerts do not appear after publishing via the Producer page**
- The WebSocket connects to `ws://localhost:8000`. Confirm FastAPI is running and the `connected` indicator in the Navbar is green.
- Spark streaming jobs must be running to process the Kafka messages into the alerts table.
- If Spark is not running, the event lands in Kafka but no alert is generated yet — start streaming jobs and the next batch will process backlogged offsets.

**`down -v` warning**
Running `docker compose down -v` deletes all named volumes including the PostgreSQL data directory, Kafka logs, Spark checkpoints, and Airflow metadata. All loaded data is permanently lost. Use `down` (without `-v`) to stop containers while keeping data.

