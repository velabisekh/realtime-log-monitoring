# Real-Time Application Log Monitoring System

A containerized application log monitoring pipeline built with **Python, PySpark, Apache Airflow, PostgreSQL, and FastAPI**.

The system processes JSON application logs, identifies failure events, calculates service-level health metrics, and exposes monitoring data through REST API endpoints.

## Architecture

```text
       JSON Application Logs
                 |
                 v
          Apache Airflow
          (Every 5 Minutes)
                 |
                 v
          Check Log Files
                 |
                 v
          PySpark Processor
                 |
        +--------+--------+
        |                 |
        v                 v
   Raw Log Staging   Metrics Staging
        |                 |
        +--------+--------+
                 |
                 v
             PostgreSQL
                 |
        +--------+--------+
        |                 |
        v                 v
  Processed Logs    Health Metrics
        |                 |
        +--------+--------+
                 |
                 v
              FastAPI
                 |
                 v
        Monitoring REST API
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Application development |
| Apache Airflow 2.9.3 | Workflow orchestration |
| PySpark 3.5.1 | Log processing and aggregation |
| PostgreSQL 15 | Data storage |
| FastAPI | REST API |
| SQLAlchemy | Database ORM |
| Docker Compose | Container orchestration |
| Java 17 | Spark runtime |
| PostgreSQL JDBC | Spark database connectivity |

## Project Structure

```text
realtime-log-monitoring-v2/
├── airflow/
│   ├── Dockerfile
│   └── requirements.txt
├── api/
│   ├── Dockerfile
│   ├── database.py
│   ├── main.py
│   ├── models.py
│   └── schemas.py
├── dags/
│   └── log_monitoring_dag.py
├── data/
│   ├── raw_logs/
│   └── sample_logs/
│       └── sample_app_logs.json
├── db/
│   ├── init/
│   │   ├── 01-create-databases.sh
│   │   └── 02-apply-schema.sh
│   └── schema.sql
├── spark_jobs/
│   └── log_processor.py
├── .env.example
├── .gitignore
├── docker-compose.yml
└── README.md
```

## Features

- Automated log-processing workflow using Apache Airflow.
- JSON log ingestion using PySpark.
- Validation and normalization of log fields.
- Failure detection based on log levels and message keywords.
- SHA-256 event identifiers for deterministic deduplication.
- One-minute service health metric aggregation.
- PostgreSQL staging and final tables.
- Conflict-safe inserts and metric updates.
- Pipeline execution history with unique Airflow run IDs.
- REST API for failure logs, service health, and metrics.
- Docker-based deployment.

## Log Processing

The Spark processor reads JSON files from the directory configured by `RAW_LOGS_PATH`.

Each log record contains:

```json
{
  "timestamp": "2026-12-22T09:00:00",
  "service": "auth-service",
  "level": "INFO",
  "message": "User login successful"
}
```

### Processing steps

1. Read JSON log files.
2. Validate timestamp, service, and level fields.
3. Normalize service names and log levels.
4. Identify failure events.
5. Generate deterministic SHA-256 event IDs.
6. Remove duplicate events within the input dataset.
7. Calculate service metrics in one-minute windows.
8. Write records to PostgreSQL staging tables.
9. Merge staging records into final tables.
10. Clean up staging records.

### Failure Detection

A log is classified as a failure when:

- Its level is `ERROR` or `CRITICAL`.
- Its message contains `exception`, `timeout`, `failed`, or `error` (case-insensitive).

Other log levels, including `INFO`, `WARNING`, and `DEBUG`, are not failures unless their message matches the configured keywords.

## Database Design

The application database contains:

| Table | Purpose |
|---|---|
| `raw_logs_processed` | Stores processed application logs |
| `service_health_metrics` | Stores one-minute service metrics |
| `pipeline_runs` | Stores Airflow pipeline execution history |
| `raw_logs_staging` | Temporary log processing records |
| `metrics_staging` | Temporary aggregated metrics |

### Data Integrity

- `event_id` uniquely identifies processed log events.
- Existing events are not inserted again.
- Service metrics use a unique service and time-window combination.
- Pipeline history uses a unique `dag_run_id` to prevent duplicate execution records.
- Staging records are cleaned after processing.

## Airflow Workflow

**DAG ID:** `realtime_log_monitoring_pipeline`

**Schedule:** Every 5 minutes (`*/5 * * * *`)

**Tasks:**

1. `check_logs_exist` – Checks for JSON log files.
2. `run_spark_log_processor` – Executes the Spark processing job.
3. `log_run_to_db` – Records pipeline execution status.

Additional configuration:

- Retries: 2
- Retry delay: 5 minutes
- Catchup: Disabled
- Executor: LocalExecutor
- Final logging task uses the `ALL_DONE` trigger rule.

The pipeline history records the Airflow run ID, execution timestamp, number of JSON files detected, and execution status.

## REST API

FastAPI exposes the following endpoints.

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Checks API and database connectivity |
| GET | `/logs/failures` | Retrieves recent failure logs |
| GET | `/services/{service_name}/health` | Retrieves service health status |
| GET | `/metrics` | Retrieves aggregated service metrics |

### Example Requests

**Health check**

```http
GET /health
```

**Recent failures**

```http
GET /logs/failures?limit=50
```

**Service health**

```http
GET /services/auth-service/health?window_minutes=60
```

**Service metrics**

```http
GET /metrics?service=auth-service
```

The API documentation is available through Swagger UI at `/docs`.

### Service Health Calculation

Failure rate:

```text
Failure Rate (%) = (Failure Count / Total Logs) * 100
```

A service is marked `DEGRADED` when its failure rate exceeds `FAILURE_THRESHOLD`. Otherwise, it is marked `HEALTHY`.

The default threshold is 5%.

## Prerequisites

- Docker Engine
- Docker Compose plugin
- Git (optional)

The application dependencies, Java runtime, and JDBC driver are installed inside the Docker images.

## Setup and Installation

### 1. Clone the repository

```bash
git clone https://github.com/velabisekh/realtime-log-monitoring.git
cd realtime-log-monitoring
```

### 2. Configure environment variables

```bash
cp .env.example .env
```

Edit `.env` and replace all placeholder values with secure credentials.

Important configuration variables:

| Variable | Description |
|---|---|
| `POSTGRES_USER` | PostgreSQL administrator |
| `POSTGRES_PASSWORD` | Administrator password |
| `DB_HOST` | Application database host |
| `DB_PORT` | Application database port |
| `DB_NAME` | Application database name |
| `DB_USER` | Application database user |
| `DB_PASSWORD` | Application database password |
| `AIRFLOW_DB_NAME` | Airflow metadata database |
| `AIRFLOW_DB_USER` | Airflow database user |
| `AIRFLOW_DB_PASSWORD` | Airflow database password |
| `SPARK_MASTER` | Spark execution master |
| `RAW_LOGS_PATH` | Input JSON directory |
| `FAILURE_THRESHOLD` | Service degradation threshold |
| `AIRFLOW_UID` | Airflow container user ID |

Also configure secure Airflow Fernet and webserver secret keys, and an Airflow administrator password.

Never commit the actual `.env` file.

### 3. Start the application

```bash
docker compose up --build -d
```

Check running containers:

```bash
docker compose ps
```

The Compose setup initializes PostgreSQL databases and schema, initializes Airflow metadata, and starts the API, Airflow webserver, and scheduler.

### 4. Add sample logs

Copy the sample JSON file into the raw input directory:

```bash
cp data/sample_logs/sample_app_logs.json data/raw_logs/
```

### 5. Access the services

| Service | Local URL |
|---|---|
| FastAPI | http://localhost:8000 |
| Swagger UI | http://localhost:8000/docs |
| API Health | http://localhost:8000/health |
| Airflow UI | http://localhost:8081 |
| PostgreSQL | localhost:5435 |

Use the Airflow administrator credentials configured in `.env`.

### 6. Verify API connectivity

```bash
curl http://localhost:8000/health
```

Expected response:

```json
{
  "status": "ok",
  "database": "connected"
}
```

## Configuration Notes

- `RAW_LOGS_PATH` determines the JSON input directory.
- `SPARK_MASTER` determines Spark execution mode.
- `FAILURE_THRESHOLD` controls service degradation classification.
- PostgreSQL data is persisted using a Docker named volume.
- Sample log files are mounted read-only inside Airflow containers.

## Current Limitations

- Spark reads the complete JSON input directory on every run rather than tracking only newly arrived files.
- Failure logs support a configurable limit but do not yet implement full offset-based pagination.
- Alert notifications for degraded services are not implemented.
- The Spark job uses local execution mode by default.

## Future Improvements

- Incremental log ingestion and processed-file tracking.
- Email or Slack alerts for degraded services.
- Pagination for failure log retrieval.
- Unit and integration test coverage.
- Monitoring dashboards and visualization.
- Production deployment with scalable Spark execution.

## Security Considerations

- Store credentials in `.env`, not in source code.
- Keep `.env` out of version control.
- Use secure and unique Airflow secret keys.
- Avoid committing production logs containing sensitive information.
- Keep database and application ports restricted to trusted environments.

## Author

**Velabisekh K**

GitHub: https://github.com/velabisekh

---

Built as a hands-on project to demonstrate log processing, workflow orchestration, database design, and backend API development.
