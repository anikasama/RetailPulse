\# RetailPulse — Setup Guide



\## 1. Prerequisites



Recommended local setup:



\- Windows 11.

\- Python 3.13.

\- Java 17.

\- Docker Desktop with WSL2.

\- Git.

\- Visual Studio Code.

\- Apache Hadoop Windows binaries for the local Spark environment used by this project.



The project was developed and tested in a Windows local environment.



\## 2. Clone the Repository



```powershell

git clone YOUR\_GITHUB\_REPOSITORY\_URL

cd RetailPulse

```



Replace the placeholder with the actual repository URL after publication.



\## 3. Create a Python Environment



```powershell

python -m venv .venv

.venv\\Scripts\\Activate.ps1

```



\## 4. Install Python Dependencies



```powershell

python -m pip install --upgrade pip

pip install -r requirements.txt

```



\## 5. Environment Configuration



Copy the example environment file:



```powershell

Copy-Item .env.example .env

```



Update credentials and connection details in `.env` as required.



Do not commit `.env` to Git.



The example PostgreSQL connection uses port `5433`, matching the local Docker Compose mapping.



\## 6. Java and Spark Configuration



Install Java 17 and configure `JAVA\_HOME`.



The development environment used:



```text

C:\\Program Files\\Eclipse Adoptium\\jdk-17.0.15.6-hotspot\\

```



The local Spark environment also used Hadoop Windows binaries under:



```text

C:\\hadoop

```



In a PowerShell terminal, configure:



```powershell

$env:HADOOP\_HOME = "C:\\hadoop"

$env:PATH = "$env:HADOOP\_HOME\\bin;$env:PATH"

```



These values may need to be adjusted for another computer.



\## 7. Start Docker Services



```powershell

docker compose up -d

```



The local infrastructure includes:



| Service | Host port |

|---|---:|

| Redpanda Kafka-compatible listener | 19092 |

| PostgreSQL | 5433 |

| MinIO API | 9000 |

| MinIO console | 9001 |



Check service status:



```powershell

docker compose ps

```



\## 8. Prepare the Olist Dataset



Place the nine required Olist CSV files inside:



```text

data/raw/

```



The ingestion process validates required files and columns before processing.



\## 9. Run the Batch Pipeline



```powershell

python -m ingestion.batch\_ingestion

python -m processing.spark\_batch\_pipeline

python -m database.load\_batch\_warehouse

```



\## 10. Run the Dashboard



```powershell

python -m streamlit run dashboard/app.py

```



\## 11. Run the Streaming Workflow



Start the event generator:



```powershell

python -m streaming.event\_generator --limit 100 --delay 0.05

```



Run Spark streaming in another terminal:



```powershell

python -m streaming.spark\_streaming

```



After stopping Spark streaming, process the available data:



```powershell

python -m processing.silver\_layer

python -m processing.gold\_layer

python -m database.load\_analytics

```



\## 12. Run Tests



```powershell

python -m pytest -v

```



\## 13. Stop Docker Services



```powershell

docker compose down

```



This stops containers but preserves named Docker volumes.



To remove volumes, a separate destructive command is required. Do not remove volumes unless you intend to delete persisted local database and service data.



\## 14. Troubleshooting



\### PostgreSQL connection failure



Check that the PostgreSQL container is running:



```powershell

docker compose ps

```



Verify that the application uses port `5433`.



\### Redpanda connection failure



Check the broker:



```powershell

docker exec retailpulse-redpanda rpk cluster health

```



Check the topic:



```powershell

docker exec retailpulse-redpanda rpk topic list

```



\### Spark startup problems



Verify Java:



```powershell

java -version

```



Verify Hadoop environment variables:



```powershell

$env:HADOOP\_HOME

```



\### Missing source files



Check that all nine required CSV files are directly inside `data/raw/`.



\### Python dependency issues



Activate the project virtual environment and reinstall dependencies:



```powershell

.venv\\Scripts\\Activate.ps1

pip install -r requirements.txt

```

