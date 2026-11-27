# RetailPulse - System Architecture

## 1. Architecture Overview

RetailPulse follows a layered data architecture with separate batch and streaming workflows.
The batch workflow processes historical e-commerce data from CSV files into analytical Parquet datasets and PostgreSQL warehouse tables.
The streaming workflow replays historical order records as simulated events through Redpanda and Spark Structured Streaming.

## 2. High-Level Architecture

`	ext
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
         SILVER LAYER                REDPANDA
              |                         |
              v                         v
          GOLD LAYER             SPARK STRUCTURED
        Star Schema                 STREAMING
              |                         |
              v                         v
        POSTGRESQL               STREAMING BRONZE
        BATCH WAREHOUSE                |
              |                         v
              |                  SILVER / GOLD
              |                         |
              +------------+------------+
                           |
                           v
                   STREAMLIT DASHBOARD
`"
"


The batch pipeline processes the historical Olist dataset.

1. Source: Nine Olist CSV files.
2. Ingestion: Validates source files and reads records in chunks.
3. Bronze: Stores ingested records in Parquet format with ingestion metadata.
4. Silver: Cleans, standardizes, casts, and deduplicates records.
5. Gold: Builds analytical dimensions and fact tables.
6. PostgreSQL: Stores the batch warehouse for analytical queries.
7. Dashboard: Displays business metrics and visualizations.

## 4. Streaming Architecture

The streaming workflow uses historical Olist order records as simulated events.

1. Python event generator reads historical order records.
2. Events are published to a Redpanda Kafka-compatible topic.
3. Spark Structured Streaming consumes the events.
4. Streaming Bronze stores the consumed events in Parquet.
5. Silver processing validates records and quarantines invalid events.
6. Gold processing creates order and delivery aggregations.
7. PostgreSQL stores streaming analytics separately from batch warehouse tables.

## 5. Storage Design

| Storage | Responsibility |
|---|---|
| CSV | Original source data |
| Bronze Parquet | Ingested records |
| Silver Parquet | Cleaned and standardized records |
| Gold Parquet | Analytical datasets |
| PostgreSQL | Queryable analytical warehouse |
| Redpanda | Event messaging |
| MinIO | Configured object storage service; not integrated into the pipeline |

## 6. Batch Warehouse Model

The batch warehouse follows a star-schema design.

### Dimension tables
- batch_dim_customers
- batch_dim_products
- batch_dim_sellers
- batch_dim_date

### Fact tables
- batch_fact_orders
- batch_fact_order_items

The fact tables use foreign-key relationships to connect analytical records to their dimensions.

## 7. Technology Responsibilities

| Technology | Responsibility |
|---|---|
| Python | Ingestion and event generation |
| Apache Spark | Batch data processing |
| Spark Structured Streaming | Streaming event processing |
| Redpanda | Kafka-compatible event broker |
| Parquet | Columnar data storage |
| PostgreSQL | Analytical database |
| Streamlit | Dashboard and visualization |
| Docker Compose | Local infrastructure |
| Pytest | Automated testing |

## 8. Design Decisions

- Parquet is used for columnar analytical storage.
- Batch and streaming analytics are maintained separately.
- Spark handles transformations and aggregations.
- PostgreSQL provides structured analytical access.
- Docker Compose simplifies local infrastructure setup.

## 9. Current Limitations

- Streaming uses historical event replay, not a genuine live event source.
- MinIO is configured but not integrated into the data pipeline.
- Airflow orchestration is deferred.
- The project currently runs in a local development environment rather than a cloud production cluster.
