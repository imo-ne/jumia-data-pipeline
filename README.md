# Jumia Data Pipeline · End-to-end Data Engineering on e-commerce data

An automated data pipeline that **scrapes laptop products from Jumia.ma**, stores the raw data in a **MinIO data lake**, refines it through a **Medallion architecture** (Bronze → Silver → Gold), loads it into a **PostgreSQL star schema** and serves it to a **Power BI dashboard**. The whole stack runs in **Docker** and is orchestrated by **Apache Airflow**.

![Power BI dashboard](docs/screenshots/powerbi-dashboard.jpg)

## Architecture

```mermaid
flowchart LR
    A["🌐 Jumia.ma"] --> B["Web scraping<br/>Python, Requests,<br/>BeautifulSoup"]
    B --> C[("MinIO · Bronze<br/>raw CSV + JSON")]
    C --> D[("MinIO · Silver<br/>cleaned & enriched")]
    D --> E[("PostgreSQL · Gold<br/>star schema")]
    E --> F["📊 Power BI<br/>dashboard"]
    G["⚙️ Apache Airflow"] -.orchestrates.-> B
    G -.-> D
    G -.-> E
```

| Layer | Where | What happens |
|---|---|---|
| **Bronze** | MinIO bucket `bronze` | Raw, immutable scrapes: a timestamped CSV batch (`jumia/batch/`) plus one JSON event per product (`jumia/streaming/`) |
| **Silver** | MinIO bucket `silver` | Cleaning with Pandas: price parsing ("150 Dhs" → 150.0), encoding fixes, deduplication, missing values |
| **Gold** | PostgreSQL `jumia_dw` | Star schema: `fact_products` + `dim_brand`, `dim_price_category`, `dim_date` |

**Feature engineering in Silver:** `is_promotion`, `discount_amount`, `discount_percentage`, brand extracted from the title (regex), and a LOW / MEDIUM / HIGH price segment based on percentiles.

## Orchestration

The Airflow DAG `jumia_data_pipeline` runs three tasks in sequence. If one fails, the following ones don't run, so the warehouse is never loaded with incomplete data.

```
scrape_jumia  →  transform_medallion  →  load_datawarehouse
```

![Airflow DAG run](docs/screenshots/airflow-dag.png)

## Data warehouse

![Star schema](docs/screenshots/star-schema.png)

`fact_products` holds the measures (price, old price, discount amount and percentage) with foreign keys to the brand, price-category and date dimensions. The DDL is in [`sql/create_datawarehouse.sql`](sql/create_datawarehouse.sql).

## Results

The Power BI dashboard ([`PowerBI.pbix`](PowerBI.pbix)) connects directly to the PostgreSQL warehouse:

| KPI | Value |
|---|---|
| Products collected | **396** |
| Products on promotion | **319** (promotion rate **80.6%**) |
| Average discount | **35.6%** |
| Average price | **253.65 MAD** |

Insights: promotions are everywhere on the platform (8 products out of 10), Dell has the highest average price, followed by HP and MSI, and most collected products fall in the LOW price segment. Many products have no brand in their title (`UNKNOWN`), which is the main improvement area (see below).

## Tech stack

| Part | Technologies |
|---|---|
| Ingestion | Python, Requests, BeautifulSoup4 |
| Data lake | MinIO (S3-compatible) |
| Transformation | Pandas |
| Data warehouse | PostgreSQL 16, psycopg2 |
| Orchestration | Apache Airflow 2.9 |
| Infrastructure | Docker, Docker Compose |
| BI | Power BI (DAX measures) |

## Project structure

```
├── dags/
│   └── jumia_pipeline_dag.py        Airflow DAG: scrape → transform → load
├── scripts/
│   ├── Scraping-Bronze.py           scraper, writes raw data to MinIO (Bronze)
│   ├── medallion-Silver-Gold.py     Silver cleaning + Gold star-schema tables
│   └── load_to_warehouse.py         loads the Gold layer into PostgreSQL
├── sql/
│   └── create_datawarehouse.sql     star schema DDL
├── docker-compose.yml               MinIO + PostgreSQL + Airflow
├── PowerBI.pbix                     dashboard
├── requirements.txt
└── .env.example                     credentials template
```

## Run it locally

**Requirements:** Docker Desktop.

```bash
git clone https://github.com/imo-ne/jumia-data-pipeline.git
cd jumia-data-pipeline
cp .env.example .env        # Windows: copy .env.example .env, then set your own passwords
docker compose up -d
```

| Service | URL |
|---|---|
| Airflow | http://localhost:8080 (user `admin` / `admin`) |
| MinIO console | http://localhost:9001 (credentials from `.env`) |
| PostgreSQL | `localhost:5432`, database `jumia_dw` |

In Airflow, turn on and trigger the **`jumia_data_pipeline`** DAG. Once it succeeds, open `PowerBI.pbix` and refresh it against your local PostgreSQL.

## Future improvements

- **Deep scraping** of product pages to fill in missing brands
- **dbt** for SQL-based Gold transformations and data lineage docs
- **Price prediction** using the price history accumulated in the warehouse
- **Cloud deployment** (AWS S3, RDS, managed Airflow)

## Project history

The commit history follows how the project evolved: a first scraper and Medallion script (May 4–5, 2026), then the star schema, warehouse loader and full Docker stack (May 6–7), then the final version with the Power BI dashboard (May 13). The [`tp1-medallion`](../../tree/tp1-medallion) branch contains the first lab of the course, where the Medallion pipeline started.

## Team

Group project by **Zineb Haddar**, **Imane Benchakroun** and **Malak Rhazouani**, supervised by **Mme Lamiae Karim** (EMSI, 2025/2026).
