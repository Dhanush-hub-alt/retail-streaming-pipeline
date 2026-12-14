# RetailStream — End-to-End Retail Data Engineering Pipeline

[![CI](https://github.com/Dhanush-hub-alt/retail-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Dhanush-hub-alt/retail-streaming-pipeline/actions/workflows/ci.yml)

RetailStream is a containerized data engineering project that streams synthetic retail transactions through Apache Kafka, orchestrates incremental ingestion and batch transformations with Apache Airflow, stores raw and curated data in PostgreSQL, and publishes analytics reports to SeaweedFS using the S3-compatible API.

## Architecture

```mermaid
flowchart TD
    P[Python transaction generator and producer] --> K[Apache Kafka: retail.orders]
    K --> B[PostgreSQL Bronze: raw events]
    B --> V[Validation and deduplication]
    V --> S[PostgreSQL Silver: clean orders]
    V --> A[Processing audit: accepted / rejected / duplicate]
    S --> G[PostgreSQL Gold: business aggregates]
    G --> Q[Data quality and reconciliation]
    A --> Q
    Q --> R[Five CSV reports]
    R --> O[SeaweedFS S3-compatible object storage]
    AF[Apache Airflow: every 2 minutes] -. orchestrates .-> B
    AF -. orchestrates .-> R
    AF -. orchestrates .-> O
```

Kafka provides event streaming; Airflow processes batches on a two-minute schedule. This is a local, cloud-compatible implementation, not a public-cloud deployment.

## Technology stack

| Component | Technology |
|---|---|
| Event streaming | Apache Kafka 4.1.2, single-node KRaft |
| Orchestration | Apache Airflow 3.4.0 |
| Data warehouse | PostgreSQL 16 |
| Processing | Python 3.11 (containers), confluent-kafka, Psycopg |
| Object storage | SeaweedFS (tested with 4.57), Boto3 |
| Containerization | Podman and Compose |
| Testing | Pytest |
| Continuous integration | GitHub Actions, Python 3.11 |

## Key features

- Synthetic retail events with configurable invalid records and duplicate messages.
- Kafka consumer commits offsets after successful database persistence.
- Raw payload retention and unique Kafka topic/partition/offset identifiers.
- Validation of required fields, identifiers, timestamps, quantities and prices.
- Deduplication by event ID and per-record processing audit.
- Daily, city, category and product sales aggregates.
- Reconciliation between raw, processed and aggregated records.
- CSV publishing and authenticated object storage uploads.
- Persistent named volumes and automated unit tests.

## Repository structure

```text
.github/workflows/ci.yml     # Continuous integration
 dags/retail_dag.py           # Airflow DAG
 retail_pipeline/             # Producer, consumer, validation, ETL, reporting, storage
 sql/schema.sql               # Bronze, Silver and Gold schema
 tests/                       # Validation and object storage unit tests
 compose.yaml                 # Container services
 Dockerfile.*                 # Service image builds
 requirements-*.txt           # Python dependencies
 .env.example                 # Environment template
```

## Local setup (Windows PowerShell)

Prerequisites: Git, Podman with a running machine and a working Compose provider, sufficient disk space and memory for Kafka, Airflow, PostgreSQL and SeaweedFS, and internet access for the initial image and package downloads.

```powershell
git clone https://github.com/Dhanush-hub-alt/retail-streaming-pipeline.git
cd retail-streaming-pipeline
podman machine list
# Start the existing machine if it is stopped:
# podman machine start
Copy-Item .env.example .env
notepad .env
```

Configure `.env` with the following variables. Replace both password placeholders with your own local development secrets. Never commit `.env`.

```dotenv
WAREHOUSE_HOST=warehouse
WAREHOUSE_PORT=5432
WAREHOUSE_DB=retail
WAREHOUSE_USER=retail
WAREHOUSE_PASSWORD=REPLACE_WITH_LOCAL_PASSWORD
S3_ENDPOINT_URL=http://seaweedfs:8333
S3_ACCESS_KEY=retailstream-local
S3_SECRET_KEY=REPLACE_WITH_GENERATED_SECRET
S3_BUCKET=retailstream-reports
S3_REGION=us-east-1
```

Generate a local storage secret if needed:

```powershell
[guid]::NewGuid().ToString('N')
```

Validate and start infrastructure:

```powershell
podman compose config --quiet
podman compose up -d kafka warehouse seaweedfs
podman compose ps
```

Once Kafka is ready, explicitly create its topic (auto-creation is disabled):

```powershell
podman compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic retail.orders --partitions 3 --replication-factor 1
```

Build the application images and start Airflow:

```powershell
podman compose build producer airflow
podman compose up -d airflow
podman compose exec airflow airflow dags list-import-errors
podman compose exec airflow airflow tasks list retail_sales_pipeline
```

The following endpoints are bound to localhost:

| Service | Endpoint |
|---|---|
| Airflow UI | http://localhost:8080 |
| Kafka | localhost:9092 |
| PostgreSQL | localhost:5433 |
| SeaweedFS S3 API | http://localhost:8333 |

For the local Airflow SimpleAuthManager setup, retrieve the generated credentials privately if needed:

```powershell
podman compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Do not publish the generated password or logs containing credentials.

## Run the pipeline

Generate a test batch once:

```powershell
podman compose run --rm producer --count 10 --invalid-every 5 --duplicate-every 3
podman compose exec airflow airflow dags unpause retail_sales_pipeline
```

Open the Airflow UI and observe the next scheduled run, or trigger the DAG manually. The batch contains 13 Kafka messages: eight valid originals, two invalid originals and three additional duplicates. On a fresh warehouse with no other messages, the expected processing audit is eight accepted, two rejected and three duplicates.

### Airflow DAG

`retail_sales_pipeline` runs every two minutes, with catchup disabled, a maximum of one active run, and two task retries.

```text
initialize_database
  -> ingest_kafka
  -> validate_transform
  -> aggregate_sales
  -> check_quality
  -> publish_reports
  -> upload_to_s3
```

Do not run the manual consumer or transformation scripts concurrently with the automated DAG.

## Data warehouse and quality

| Layer | Tables / purpose |
|---|---|
| Bronze | `bronze.orders`: raw Kafka events; `bronze.processing_results`: processing audit |
| Silver | `silver.orders`: validated, deduplicated retail transactions |
| Gold | `gold.daily_sales`, `gold.city_sales`, `gold.category_sales`, `gold.product_sales` |

Verify processing results:

```powershell
podman compose exec warehouse psql -U retail -d retail -c "SELECT status, COUNT(*) FROM bronze.processing_results GROUP BY status ORDER BY status;"
podman compose exec warehouse psql -U retail -d retail -c "SELECT COUNT(*) FROM silver.orders;"
podman compose exec warehouse psql -U retail -d retail -c "SELECT SUM(total_orders), SUM(total_revenue) FROM gold.daily_sales;"
```

## Object storage

The DAG publishes five reports to the `retailstream-reports` bucket under the `reports/` prefix:

- `daily_sales.csv`
- `city_sales.csv`
- `category_sales.csv`
- `product_sales.csv`
- `data_quality.csv`

List the uploaded objects and inspect the data quality report:

```powershell
podman compose exec airflow python -c "from retail_pipeline.object_storage import list_reports; list_reports()"
podman compose exec airflow python -c "import os; from retail_pipeline.object_storage import get_s3_client; print(get_s3_client().get_object(Bucket=os.environ['S3_BUCKET'], Key='reports/data_quality.csv')['Body'].read().decode('utf-8'))"
```

Reports are updated at the same object keys on subsequent runs. The project uses a local SeaweedFS endpoint rather than AWS S3.

## Verified demonstration results

Results observed on December 14, 2026, for the cumulative demonstration dataset:

| Metric | Result |
|---|---:|
| Processed raw records | 247 |
| Accepted transactions | 222 |
| Rejected transactions | 16 |
| Duplicate transactions | 9 |
| Published CSV objects | 5 |
| Unit tests | 17 / 17 passed |

Accepted + rejected + duplicate = 247. Results from fresh or additional batches will differ.

## Automated testing and CI

Run unit tests locally:

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

The suite includes 14 validation tests and three mocked object storage tests. The real infrastructure integration was demonstrated separately. GitHub Actions runs syntax checks, unit tests and dependency checks on Python 3.11 for pushes and pull requests to `main`, and supports manual dispatch.

- Local test run: 17 passed in 1.28 seconds.
- GitHub Actions: 17 passed in 0.71 seconds on Linux with Python 3.11.18.
- [Verified CI run](https://github.com/Dhanush-hub-alt/retail-streaming-pipeline/actions/runs/49240867650)

This workflow implements CI, not automated deployment.

## Stop services safely

Pause the DAG and ensure active tasks have completed before stopping services:

```powershell
podman compose exec airflow airflow dags pause retail_sales_pipeline
podman compose stop
```

Named volumes retain Kafka, warehouse, Airflow and SeaweedFS data. Avoid `podman compose down -v` unless intentionally deleting the demonstration data.

## Scope and future enhancements

This project is designed for local development and demonstration with synthetic data. It does not implement high availability, production TLS, public-cloud deployment, or a BI dashboard. Future enhancements may include managed cloud object storage, production authentication and secret management, additional integration tests, observability, and automated deployment.

## Author

Dhanush Kumar B — Computer Science and Engineering

[GitHub profile](https://github.com/Dhanush-hub-alt)
