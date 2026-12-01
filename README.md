# End-to-End Cloud-Native E-Commerce Data Platform (Lakehouse + Warehouse)

[![Data Platform CI Pipeline](https://github.com/vivekkulthe-dev/modern-data-platform/actions/workflows/ci_pipeline.yml/badge.svg)](https://github.com/vivekkulthe-dev/modern-data-platform/actions/workflows/ci_pipeline.yml)

An enterprise-grade, **100% cloud-hosted modern data engineering platform** built on zero-cost managed cloud tiers. This platform ingests both batch relational transactions and real-time clickstream telemetry, curates them using the **Medallion Architecture** with **Delta Lake** on AWS S3, models a **Kimball Star Schema** in **Google BigQuery** via **dbt Cloud**, orchestrates end-to-end workflows with **Apache Airflow**, enforces quality gates via **GitHub Actions CI/CD**, and serves executive KPIs in **Google Looker Studio**.

---

## 1. End-to-End Architecture

```text
+---------------------------------------------------------------------------------------------------+
|                                 OPERATIONAL SOURCES (Cloud SaaS)                                  |
|                                                                                                   |
|         [Neon Serverless PostgreSQL]                          [Aiven Apache Kafka]                |
|         3NF Relational OLTP Store                             Real-Time Event Broker              |
|         (customers, products, orders, items)                  (Topic: 'orders-stream', TLS/SASL)  |
+---------------------------------------------------------------------------------------------------+
                       │                                                      │
                       │ Batch OLTP Sync                                      │ Streaming Telemetry
                       │ (Python / psycopg2)                                  │ (confluent-kafka)
                       │                                                      ▼
                       │                            +-----------------------------------------------+
                       │                            |     LAKEHOUSE LAYER (AWS S3 + Delta Lake)     |
                       │                            |                                               |
                       │                            |  [Bronze] s3://.../bronze/orders_stream/    |
                       │                            |           Immutable raw JSON batches          |
                       │                            |                     │                         |
                       │                            |                     ▼ (Deduplicate & Cast)    |
                       │                            |  [Silver] s3://.../silver/orders_events/    |
                       │                            |           ACID Delta Lake (_delta_log/)     |
                       │                            |           Partitioned by event_date           |
                       │                            +-----------------------------------------------+
                       │                                                      │
                       │                                                      │ Staged Parquet Export
                       ▼                                                      ▼
+---------------------------------------------------------------------------------------------------+
|                            ANALYTICAL WAREHOUSE (Google BigQuery Sandbox)                         |
|                                                                                                   |
|   [Raw Staging Dataset: raw_stage]                                                                |
|     ├── raw_categories, raw_customers, raw_products, raw_orders, raw_order_items                  |
|     └── staging_orders_events (Enriched with _loaded_at & _source_file_uri audit metadata)        |
|                                                 │                                                 |
|                                                 ▼ (dbt Cloud: Views -> Kimball Star Schema)       |
|   [Gold Analytics Marts: analytics_marts]                                                         |
|     ├── Dimensions: dim_customers, dim_products                                                   |
|     └── Facts:      fact_orders, fact_clickstream_events                                          |
+---------------------------------------------------------------------------------------------------+
                       │                                                      ▲
                       ▼                                                      │
+---------------------------------------+            +----------------------------------------------+
|   BUSINESS INTELLIGENCE (Serving)     |            |   ORCHESTRATION & CI/CD GOVERNANCE           |
|                                       |            |                                              |
|   [Google Looker Studio]              |            |   [Apache Airflow]                           |
|   - Gross Revenue, Total Orders, AOV  |            |     DAG: ecommerce_end_to_end_pipeline       |
|   - Daily Revenue & Payment Breakdown |            |   [GitHub Actions CI]                        |
|   - Clickstream Conversion Funnel     |            |     Automated Ruff Linting & dbt Validation  |
+---------------------------------------+            +----------------------------------------------+
```

---

## 2. Technology Stack & Architectural Decisions

| Layer | Technology | Why It Was Chosen |
| :--- | :--- | :--- |
| **OLTP Database** | **Neon Serverless PostgreSQL** | Normalized **3NF** relational schema enforcing ACID referential integrity across 5 core e-commerce entities (`categories`, `customers`, `products`, `orders`, `order_items`). |
| **Event Streaming** | **Aiven Apache Kafka** | Decouples high-velocity user telemetry (`PAGE_VIEW`, `ADD_TO_CART`, `CHECKOUT_INITIATED`, `CHECKOUT_COMPLETED`) from OLTP databases. Uses `customer_id` partitioning keys and idempotent producers (`acks=all`). |
| **Lakehouse Storage** | **AWS S3 + Delta Lake (`deltalake`)** | Implements the **Medallion Architecture** (Bronze raw JSON $\rightarrow$ Silver deduplicated Parquet governed by `_delta_log/` ACID commits and `event_date` partitioning). |
| **Cloud Warehouse** | **Google BigQuery** | Serverless columnar warehouse separating storage and compute, isolating raw ingestion (`raw_stage`) from curated business marts (`analytics_marts`). |
| **Analytics Engineering** | **dbt Cloud** | Transforms raw staging data into a **Kimball Star Schema** (`dim_customers`, `dim_products`, `fact_orders`, `fact_clickstream_events`) backed by automated `unique`, `not_null`, and `relationships` tests. |
| **Orchestration** | **Apache Airflow** | Coordinates parallel batch/streaming ingestion, cross-cloud S3-to-BigQuery staging, and synchronous dbt Cloud job execution via REST API polling. |
| **CI/CD & Governance** | **GitHub Actions** | Runs automated Python linting (`ruff`), Airflow DAG AST validation, and dbt YAML/Jinja SQL checks on every push and pull request. |
| **BI & Visualization** | **Google Looker Studio** | Connects natively to BigQuery `analytics_marts` to visualize revenue KPIs, payment distributions, and clickstream conversion funnels. |

---

## 3. Repository Structure

```text
modern-data-platform/
├── .github/
│   └── workflows/
│       └── ci_pipeline.yml              # GitHub Actions CI (Ruff lint, DAG & dbt checks)
├── airflow/
│   └── dags/
│       └── ecommerce_end_to_end_dag.py  # Master Airflow DAG orchestrating Ch 2–6
├── config/                              # Local TLS certs (ca.pem) & GCP key (git-ignored)
├── lakehouse/
│   ├── lakehouse_bronze_silver.py       # Kafka -> AWS S3 Bronze JSON & Silver Delta Lake
│   └── export_silver_to_staging.py      # Delta Lake active snapshot -> S3 Parquet export
├── macros/
│   └── generate_schema_name.sql         # Custom dbt schema routing macro
├── models/
│   ├── staging/                         # 1:1 cleaned staging views & sources.yml
│   │   ├── sources.yml
│   │   ├── stg_categories.sql
│   │   ├── stg_customers.sql
│   │   ├── stg_products.sql
│   │   ├── stg_orders.sql
│   │   └── stg_clickstream_events.sql
│   └── marts/                           # Kimball Star Schema tables & schema.yml tests
│       ├── schema.yml
│       ├── dim_customers.sql
│       ├── dim_products.sql
│       ├── fact_orders.sql
│       └── fact_clickstream_events.sql
├── oltp_postgres/
│   ├── schema.sql                       # 3NF PostgreSQL DDL with foreign keys & indexes
│   └── seed_db.py                       # Synthetic e-commerce data generator (Faker)
├── streaming/
│   ├── producer.py                      # Idempotent Kafka JSON event producer
│   └── consumer.py                      # Kafka consumer with schema & latency audit
├── warehouse/
│   ├── neon_to_bigquery_loader.py       # Batch OLTP PostgreSQL -> BigQuery raw_stage
│   └── s3_to_bigquery_loader.py         # Staged S3 Parquet -> BigQuery with audit columns
├── dbt_project.yml                      # dbt materialization & project configuration
└── README.md
```

---

## 4. Data Modeling & Quality Guarantees

* **Kimball Star Schema (`analytics_marts`):**
  * `dim_customers`: Master customer dimension enriched with lifetime order counts, total lifetime value (LTV), and first/last order timestamps.
  * `dim_products`: Conformed product catalog joined with category and department hierarchies, unit cost, and unit margin.
  * `fact_orders`: Order-level transactional fact table enriched with distinct item counts, total units, shipping, tax, and gross order revenue.
  * `fact_clickstream_events`: Event-level behavioral telemetry joined with customer geography for funnel conversion analysis.
* **Automated Data Contracts (`dbt test`):** Every build validates primary key uniqueness (`unique`), completeness (`not_null`), and foreign key integrity (`relationships` between `fact_orders.customer_id` and `dim_customers.customer_id`).

---

## 5. Quickstart & Reproduction

1. **Clone & Configure Environment:**
   ```bash
   git clone [https://github.com/vivekkulthe-dev/modern-data-platform.git](https://github.com/vivekkulthe-dev/modern-data-platform.git)
   cd modern-data-platform
   pip install psycopg2-binary confluent-kafka deltalake pyarrow boto3 pandas google-cloud-bigquery db-dtypes python-dotenv faker
   ```
2. **Configure `.env` Credentials:** Populate Neon PostgreSQL, Aiven Kafka (`config/ca.pem`), AWS S3, Google BigQuery (`config/gcp_key.json`), and dbt Cloud API credentials.
3. **Run End-to-End Pipeline:**
   * Seed OLTP database: `python oltp_postgres/seed_db.py`
   * Stream clickstream telemetry: `python streaming/producer.py 100`
   * Execute Lakehouse & Warehouse sync via Airflow DAG (`ecommerce_end_to_end_pipeline`) or run individual scripts in `lakehouse/` and `warehouse/`.
