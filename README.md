\# RetailPulse

\### Real-Time E-Commerce Data Lakehouse \& Analytics Platform



RetailPulse is an end-to-end data engineering project that processes historical e-commerce data through a batch lakehouse pipeline and a simulated event-streaming pipeline.



The platform uses Apache Spark for data processing, Parquet for analytical storage, Redpanda for Kafka-compatible event messaging, PostgreSQL for analytics, and Streamlit for visualization.



The project demonstrates data ingestion, multi-layer data processing, data quality validation, dimensional modeling, event streaming, analytical querying, and dashboard development.



\---



\## Project Overview



RetailPulse uses the Brazilian Olist e-commerce dataset to demonstrate two complementary data-processing workflows:



\*\*1. Batch Processing\*\*



Historical CSV data is ingested into a Bronze layer, transformed into cleaned Silver datasets, and modeled into Gold analytical tables.



\*\*2. Streaming Simulation\*\*



Historical order records are replayed as simulated events through Redpanda. Spark Structured Streaming processes these events and writes streaming analytics datasets.



The batch warehouse and streaming analytics are maintained separately.



\---



\## Architecture



```text

&#x20;               OLIST HISTORICAL DATASET

&#x20;                        |

&#x20;                        v

&#x20;                CSV DATA INGESTION

&#x20;                        |

&#x20;                        v

&#x20;                 BRONZE LAYER

&#x20;                   Parquet

&#x20;                        |

&#x20;            +-----------+-----------+

&#x20;            |                       |

&#x20;            v                       v

&#x20;      BATCH PROCESSING        EVENT REPLAY

&#x20;      Apache Spark             Python Producer

&#x20;            |                       |

&#x20;            v                       v

&#x20;       SILVER LAYER              REDPANDA

&#x20;        Parquet               Kafka Topic

&#x20;            |                       |

&#x20;            v                       v

&#x20;        GOLD LAYER          SPARK STRUCTURED

&#x20;      Star Schema              STREAMING

&#x20;            |                       |

&#x20;            v                       v

&#x20;      POSTGRESQL             STREAMING BRONZE

&#x20;      BATCH WAREHOUSE              |

&#x20;                                   v

&#x20;                             SILVER / GOLD

&#x20;                                   |

&#x20;                                   v

&#x20;                               POSTGRESQL



&#x20;                  STREAMLIT DASHBOARD

&#x20;                          |

&#x20;                +---------+---------+

&#x20;                |                   |

&#x20;            Batch Analytics   Streaming Analytics

```



\---



\## Technology Stack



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



\---



\## Dataset



The project uses the Brazilian Olist e-commerce dataset.



The source contains nine CSV files covering:



\- Customers

\- Geolocation

\- Orders

\- Order items

\- Payments

\- Reviews

\- Products

\- Sellers

\- Product category translations



\*\*Source volume:\*\* 1,550,922 rows across the nine source tables.



\---



\## Implemented Features



\- CSV ingestion with chunk-based reading.

\- Bronze Parquet storage.

\- Batch processing using Apache Spark.

\- Silver-layer cleaning and standardization.

\- Gold-layer analytical modeling.

\- Star-schema warehouse.

\- Data quality checks and reporting.

\- Redpanda event messaging.

\- Historical order-event replay.

\- Spark Structured Streaming.

\- PostgreSQL analytical storage.

\- Streamlit dashboard.

\- Automated unit and component tests.



\---



\## Verified Batch Processing Results



| Dataset | Records |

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



The batch Gold warehouse contains six tables:



\- `dim\_customers`

\- `dim\_products`

\- `dim\_sellers`

\- `dim\_date`

\- `fact\_orders`

\- `fact\_order\_items`



All 16 critical batch data-quality checks passed in the verified pipeline run.



\---



\## Streaming Implementation



The streaming workflow uses historical Olist order records as simulated events.



```text

Historical Order Records

&#x20;         |

&#x20;         v

&#x20;   Python Producer

&#x20;         |

&#x20;         v

&#x20;      Redpanda

&#x20;         |

&#x20;         v

&#x20;Spark Structured Streaming

&#x20;         |

&#x20;         v

&#x20;  Streaming Bronze

&#x20;         |

&#x20;         v

&#x20;   Silver Processing

&#x20;         |

&#x20;         v

&#x20;    Gold Analytics

&#x20;         |

&#x20;         v

&#x20;    PostgreSQL

```



\*\*Important:\*\* This is a historical event-replay simulation, not a live e-commerce event source. Streaming dashboard metrics represent the processed replayed events, not the entire historical dataset.



\---



\## Project Structure



```text

RetailPulse/

|

├── config/

├── dashboard/

├── data/

│   ├── raw/

│   ├── bronze/

│   ├── silver/

│   ├── gold/

│   ├── sample/

│   └── reports/

|

├── database/

├── docs/

├── infrastructure/

├── ingestion/

├── orchestration/

├── processing/

├── scripts/

├── streaming/

├── tests/

|

├── .env.example

├── .gitignore

├── docker-compose.yml

├── pytest.ini

├── requirements.txt

└── README.md

```



\---



\## Local Setup



\### 1. Clone the repository



```bash

git clone YOUR\_GITHUB\_REPOSITORY\_URL

cd RetailPulse

```



\### 2. Create a virtual environment



```bash

python -m venv .venv

```



Activate it on Windows:



```powershell

.venv\\Scripts\\Activate.ps1

```



\### 3. Install dependencies



```powershell

pip install -r requirements.txt

```



\### 4. Configure environment variables



Copy `.env.example` to `.env` and update local credentials if necessary.



\### 5. Start infrastructure



```powershell

docker compose up -d

```



\### 6. Download and prepare the Olist dataset



Place the nine required CSV files in `data/raw/`.



\### 7. Run batch ingestion



```powershell

python -m ingestion.batch\_ingestion

```



\### 8. Run batch processing



```powershell

python -m processing.spark\_batch\_pipeline

```



\### 9. Load the batch warehouse



```powershell

python -m database.load\_batch\_warehouse

```



\### 10. Start the dashboard



```powershell

python -m streamlit run dashboard/app.py

```



For streaming, start the event generator and Spark streaming consumer in separate terminals. See `docs/pipeline\_workflow.md` for the full execution order.



\---



\## Testing



Run:



```powershell

python -m pytest -v

```



The latest recorded test run completed with:



\*\*48 passed.\*\*



\---



\## Project Limitations and Future Improvements



\- Replace historical event replay with a genuine live event source.

\- Integrate MinIO into Bronze, Silver, and Gold storage.

\- Add workflow orchestration using Apache Airflow.

\- Improve end-to-end streaming recovery and monitoring.

\- Add pipeline observability and performance benchmarking.

\- Introduce cloud deployment.



These are planned improvements, not currently completed features.



\---



\## Documentation



Additional project documentation is available in the `docs/` directory:



\- Architecture

\- Pipeline workflow

\- Data dictionary

\- Setup guide

\- Performance report



\---



\## Author



Developed as a data engineering portfolio project to demonstrate batch processing, streaming concepts, analytical data modeling, and data visualization.

