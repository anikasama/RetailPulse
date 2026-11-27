\# RetailPulse — Pipeline Workflow



\## 1. Batch Workflow



\### Step 1: Source Data



The Olist dataset provides nine CSV files.



\### Step 2: Ingestion



Run:



```powershell

python -m ingestion.batch\_ingestion

```



The ingestion process:

\- Validates the source directory.

\- Checks the required files and columns.

\- Reads data in chunks.

\- Converts source data to Parquet.

\- Adds ingestion metadata.

\- Creates an ingestion manifest.



\### Step 3: Bronze Layer



The Bronze layer stores ingested source data in Parquet format.



\### Step 4: Spark Processing



Run:



```powershell

python -m processing.spark\_batch\_pipeline

```



Spark:

\- Reads Bronze datasets.

\- Cleans and standardizes records.

\- Handles duplicates.

\- Converts data types.

\- Performs data-quality checks.

\- Writes Silver datasets.

\- Creates Gold analytical tables.



\### Step 5: PostgreSQL Loading



Run:



```powershell

python -m database.load\_batch\_warehouse

```



The batch loader loads the Gold dimension and fact tables into PostgreSQL.



\### Step 6: Dashboard



Run:



```powershell

python -m streamlit run dashboard/app.py

```



The dashboard displays batch warehouse metrics and visualizations.



\---



\## 2. Streaming Workflow



\### Step 1: Start Infrastructure



```powershell

docker compose up -d

```



\### Step 2: Generate Events



```powershell

python -m streaming.event\_generator --limit 100 --delay 0.05

```



The event generator reads historical Olist order records and publishes simulated events.



\### Step 3: Start Spark Streaming



In a separate terminal, configure the Windows Hadoop environment if required:



```powershell

$env:HADOOP\_HOME = "C:\\hadoop"

$env:PATH = "$env:HADOOP\_HOME\\bin;$env:PATH"

```



Then run:



```powershell

python -m streaming.spark\_streaming

```



The Spark streaming application reads events from Redpanda and writes streaming Bronze Parquet data.



\### Step 4: Process Silver



After stopping the streaming application with Ctrl+C:



```powershell

python -m processing.silver\_layer

```



This processes the available streaming Bronze records, removes duplicate event IDs, validates records, and writes valid and quarantined outputs.



\### Step 5: Create Gold Analytics



```powershell

python -m processing.gold\_layer

```



This creates streaming Gold datasets and business metrics.



\### Step 6: Load Streaming Analytics



```powershell

python -m database.load\_analytics

```



This loads the streaming Gold outputs into the streaming analytics tables in PostgreSQL.



\### Step 7: View Dashboard



```powershell

python -m streamlit run dashboard/app.py

```



\---



\## 3. Important Execution Notes



\- Start Docker infrastructure before producing or consuming events.

\- Redpanda must be available before the event generator runs.

\- Spark streaming runs continuously and must be stopped before offline Silver and Gold processing.

\- Silver and Gold processing use the streaming Bronze data already written to disk.

\- Batch warehouse loading and streaming analytics loading are separate operations.

\- The streaming workflow uses historical replay, not a genuine live source.

\- The project does not currently provide one automated command to execute every stage.



\## 4. Output Locations



| Layer | Output |

|---|---|

| Raw | `data/raw/` |

| Batch Bronze | `data/bronze/` |

| Batch Silver | `data/silver/batch/` |

| Batch Gold | `data/gold/warehouse/` |

| Streaming Bronze | `data/bronze/streaming\_orders/` |

| Streaming Silver | `data/silver/streaming\_orders/` |

| Streaming Gold | `data/gold/streaming\_orders/` |

| Checkpoints | `data/checkpoints/` |

| Quality reports | `data/reports/` |

