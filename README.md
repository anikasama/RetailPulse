# RetailPulse
### Real-Time E-Commerce Data Lakehouse & Analytics Platform

RetailPulse is an end-to-end data engineering project that demonstrates historical batch processing and simulated event streaming through a unified e-commerce analytics platform.

Built using **Python, Apache Spark, Redpanda, Parquet, PostgreSQL, and Streamlit**, the platform transforms raw Brazilian Olist e-commerce data into structured analytical datasets and interactive business insights.

It demonstrates data ingestion, lakehouse architecture, multi-layer transformations, data quality validation, dimensional modeling, event streaming, analytical querying, and dashboard development.

---

## Dashboard Preview

RetailPulse provides a unified dashboard for exploring historical batch analytics and simulated streaming analytics.

### Full Dashboard Overview

![RetailPulse Dashboard](docs/screenshots/1.png)

### Historical Batch Analytics

Explore the complete Olist historical dataset through order, payment, delivery, product, and customer analytics.

| Dashboard Screenshots | |
|---|---|
| ![Screenshot 2](docs/screenshots/2.png) | ![Screenshot 3](docs/screenshots/3.png) |
| ![Screenshot 4](docs/screenshots/4.png) | ![Screenshot 5](docs/screenshots/5.png) |
| ![Screenshot 6](docs/screenshots/6.png) | ![Screenshot 7](docs/screenshots/7.png) |

### Simulated Streaming Analytics

Historical order records are replayed as events through Redpanda and processed using Spark Structured Streaming.

| Dashboard Screenshots | |
|---|---|
| ![Screenshot 8](docs/screenshots/8.png) | ![Screenshot 9](docs/screenshots/9.png) |
| ![Screenshot 10](docs/screenshots/10.png) | |

**Note:** Streaming analytics uses simulated historical events, not live e-commerce transactions. The verified dashboard sample contains 100 unique events.

---

## Architecture

```text
                 OLIST HISTORICAL DATASET
                           |
                           v
                    CSV INGESTION
                           |
                           v
                     BRONZE LAYER
                        Parquet
                           |
              +------------+------------+
              |                         |
              v                         v
        BATCH PROCESSING           EVENT REPLAY
        Apache Spark               Python Producer
              |                         |
              v                         v
         SILVER LAYER               REDPANDA
           Parquet                Kafka Topic
              |                         |
              v                         v
          GOLD LAYER           SPARK STRUCTURED
         Star Schema                STREAMING
              |                         |
              v                         v
         POSTGRESQL              STREAMING BRONZE
       Batch Warehouse                 |
                                        v
                                  SILVER / GOLD
                                        |
                                        v
                                   POSTGRESQL

                    STREAMLIT DASHBOARD
                             |
                   +---------+---------+
                   |                   |
              Batch Analytics    Streaming Analytics
```

The batch warehouse and streaming analytics are maintained separately.

## Technology Stack

| Category | Technology |
|---|---|
| Programming | Python |
| Batch processing | Apache Spark |
| Streaming processing | Spark Structured Streaming |
| Messaging | Redpanda (Kafka-compatible) |
| Storage format | Apache Parquet |
| Database | PostgreSQL |
| Dashboard | Streamlit |
| Data manipulation | Pandas, PyArrow |
| Testing | Pytest |
| Infrastructure | Docker Compose |
| Object storage configuration | MinIO |

MinIO is configured in the Docker environment but is not currently integrated into the processing pipeline.

## Dataset

The project uses the Brazilian Olist e-commerce dataset.

The source consists of nine CSV files covering:

- Customers
- Geolocation
- Orders
- Order items
- Payments
- Reviews
- Products
- Sellers
- Product category translations

**Total source volume: 1,550,922 rows across nine source tables.**

## Key Features

- CSV ingestion with chunk-based reading.
- Bronze-layer Parquet storage.
- Apache Spark batch processing.
- Silver-layer cleaning and standardization.
- Gold-layer analytical modeling.
- Star-schema warehouse design.
- Data quality checks and reporting.
- Redpanda event messaging.
- Historical order-event replay.
- Spark Structured Streaming.
- PostgreSQL analytical storage.
- Interactive Streamlit dashboard.
- Automated unit and component tests.

## Verified Batch Processing Results

| Silver Dataset | Records |
|---|---:|
| Customers | 99,441 |
| Geolocation | 1,000,163 |
| Orders | 99,441 |
| Order items | 112,650 |
| Order payments | 103,886 |
| Order reviews | 98,410 |
| Products | 32,951 |
| Sellers | 3,095 |
| Category translations | 71 |

### Gold Warehouse

The batch Gold warehouse contains six analytical tables:

- `dim_customers`
- `dim_products`
- `dim_sellers`
- `dim_date`
- `fact_orders`
- `fact_order_items`

**347,212 records** were loaded across the six verified PostgreSQL batch tables.

**Data quality:** All 16 critical batch data-quality checks passed in the verified pipeline run.

## Batch Analytics

The dashboard provides the following historical business metrics:

| Metric | Verified Result |
|---|---:|
| Total orders | 99,441 |
| Order items | 112,650 |
| Total order payments | ₹16,008,872.12 |
| Average order payment | ₹160.99 |
| Average review score | 4.09 / 5 |
| Average delivery time | 12.50 days |

Additional visualizations include order status distribution, monthly order trends, delivery performance, product category sales, customer state distribution, and recent orders.

## Streaming Implementation

The streaming workflow replays historical Olist order records as simulated events.

```text
Historical Order Records
          |
          v
     Python Producer
          |
          v
       Redpanda
          |
          v
Spark Structured Streaming
          |
          v
   Streaming Bronze
          |
          v
   Silver Processing
          |
          v
    Gold Analytics
          |
          v
     PostgreSQL
          |
          v
      Dashboard
```

### Verified Streaming Sample

| Metric | Result |
|---|---:|
| Unique processed events | 100 |
| Delivered orders | 98 |
| Average delivery time | 12.19 days |
| Late delivery rate | 7.14% |

**Important:** These metrics represent a verified sample of 100 unique simulated historical events. They do not represent all 99,441 historical orders or a live production event stream.

## Project Structure

```text
RetailPulse/
│
├── config/
├── dashboard/
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── sample/
│   └── reports/
│
├── database/
├── docs/
│   └── screenshots/
├── infrastructure/
├── ingestion/
├── orchestration/
├── processing/
├── streaming/
├── tests/
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── pytest.ini
├── requirements.txt
└── README.md
```

Generated datasets, checkpoints, environment files, and local credentials are excluded from version control.

## Local Setup

### 1. Clone the repository

```bash
git clone https://github.com/anikasama/RetailPulse.git
cd RetailPulse
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate on Windows:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
pip install -r requirements.txt
```

### 4. Configure environment variables

Copy `.env.example` to `.env` and configure local credentials as required.

### 5. Start infrastructure

```powershell
docker compose up -d
```

### 6. Prepare the dataset

Place the nine required Olist CSV files in:

```text
data/raw/
```

### 7. Run batch ingestion

```powershell
python -m ingestion.batch_ingestion
```

### 8. Run batch processing

```powershell
python -m processing.spark_batch_pipeline
```

### 9. Load the batch warehouse

```powershell
python -m database.load_batch_warehouse
```

### 10. Launch the dashboard

```powershell
python -m streamlit run dashboard/app.py
```

For the streaming workflow, start the event producer and Spark Structured Streaming consumer in separate terminals. Refer to `docs/pipeline_workflow.md` for the detailed execution sequence.

## Testing

Run the automated test suite:

```powershell
python -m pytest -v
```

**Latest verified test result: 48 passed.**

## Documentation

Additional technical documentation is available in `docs/`:

- `architecture.md` – System architecture.
- `pipeline_workflow.md` – Pipeline execution workflow.
- `data_dictionary.md` – Dataset and table descriptions.
- `setup_guide.md` – Local setup instructions.
- `performance_report.md` – Performance and validation report.

## Limitations and Future Improvements

The following are planned improvements, not currently implemented features:

- Replace historical event replay with a genuine live event source.
- Integrate MinIO into Bronze, Silver, and Gold storage.
- Add Apache Airflow workflow orchestration.
- Improve end-to-end streaming recovery and monitoring.
- Add pipeline observability and performance benchmarking.
- Introduce cloud deployment.

## Author

Developed as a data engineering portfolio project to demonstrate batch data processing, streaming concepts, lakehouse architecture, analytical data modeling, and data visualization.

**Technologies:** Python · Apache Spark · Redpanda · Parquet · PostgreSQL · Streamlit
