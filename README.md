# 🚀 Self-Service Data Pipeline Platform

A production-style, config-driven data engineering platform for building, validating, and orchestrating pipelines using DuckDB and Apache Airflow.

---

## Table of Contents

- Overview
- Key Features
- Architecture
- Project Structure
- Installation
- Usage
    - Run pipelines
    - Inspect tables & monitoring
    - DAG generation
- Airflow with Docker
- Example Pipeline Config
- Metadata Tables
- Troubleshooting
- Implemented Tasks
- Future Improvements
- Author

---

## Overview

This project demonstrates an end-to-end data pipeline system where users can:

- Define pipelines using YAML configuration files
- Ingest data from CSV and API sources
- Apply SQL transformations
- Enforce data quality checks and detect schema drift
- Track metadata, run history, and config versions
- Orchestrate pipelines with Apache Airflow using Docker

---

## Key Features

- Config-driven pipelines (YAML)
- Incremental loading with watermark tracking
- Built-in data quality validation (min_rows, not_null, unique)
- Metadata tracking & observability
- Dockerized Airflow orchestration
- Modular, testable architecture

---

## Architecture

Simple flow:

YAML Configs → Pipeline Executor → (CSV/API Ingest, Transform (SQL), Quality Checks) → DuckDB Warehouse → Metadata Logging → Airflow DAGs

ASCII diagram:
```text
            +----------------------+
            |   YAML Configs       |
            +----------+-----------+
                     |
                     v
            +----------------------+
            |  Pipeline Executor   |
            +----------+-----------+
                     |
    -----------------------------------------
    |                |                      |
    v                v                      v
CSV/API Ingest  Transform (SQL)    Quality Checks
    |                |                      |
    -----------------------------------------
                     |
                     v
            +----------------------+
            |   DuckDB Warehouse   |
            +----------------------+
                     |
                     v
            +----------------------+
            |   Metadata Logging   |
            +----------------------+
                     |
                     v
            +----------------------+
            |     Airflow DAGs     |
            +----------------------+
```

---

## Project Structure

```
configs/                # YAML pipeline configs
data_sources/           # Source CSV files
generated_dags/         # Auto-generated Airflow DAGs

pipeline_platform/
    sources/              # CSV and API ingestion
    warehouse/            # DuckDB client
    metadata/             # Registry and run logging
    orchestration/        # DAG generation
    config_parser.py      # YAML → dataclass parsing
    validator.py          # Config validation
    pipeline_generator.py # Pipeline execution engine

tests/                  # Pytest test suite

main.py                 # CLI entry point
docker-compose.yml      # Airflow + Postgres orchestration
Dockerfile.airflow      # Custom Airflow image
requirements.txt        # Python dependencies
```

---

## Installation

Clone the repository:
```bash
git clone https://github.com/Emzzy123/self-service-data-platform.git
cd self-service-data-platform
```

Create and activate a virtual environment:
```bash
python -m venv .venv
# macOS / Linux
source .venv/bin/activate

# Windows (PowerShell)
.venv\Scripts\Activate.ps1

# Windows (cmd.exe)
.venv\Scripts\activate
```

Install dependencies:
```bash
pip install -r requirements.txt
```

---

## Usage

Run a single pipeline:
```bash
python main.py run --config configs/customers.yaml
```

Run a pipeline and bypass schema validation:
```bash
python main.py run --config configs/customers.yaml --force
```

Run all pipelines in a directory:
```bash
python main.py run-all --config-dir configs
```

CLI commands for inspecting tables:
```bash
python main.py show-table --table raw_customers
python main.py show-table --table raw_sales_orders
python main.py show-table --table metadata_pipelines
python main.py show-table --table metadata_pipeline_runs
python main.py show-table --table metadata_watermarks
python main.py show-table --table metadata_schemas
```

Monitoring & metadata:
```bash
python main.py status
python main.py config-history --pipeline customers
```

DAG generation:
```bash
python main.py generate-dag --config configs/customers.yaml
python main.py generate-dag --config configs/sales_orders.yaml
python main.py generate-dag --config configs/api_orders.yaml
# Generated files are written to generated_dags/
```

---

## Airflow with Docker

1. Create a `.env` file (example):
```
AIRFLOW_UID=50000
AIRFLOW__CORE__FERNET_KEY=your_generated_fernet_key_here
```
Generate a Fernet key:
```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

2. Initialize Airflow:
```bash
docker compose up airflow-init
```

3. Start Airflow services:
```bash
docker compose up --build -d
```

4. Open the Airflow UI: http://localhost:8080  
Default credentials: username: admin / password: admin

5. Trigger DAGs via UI (enable DAG, trigger manually, check Graph view). Verify runs in DuckDB:
```bash
python main.py show-table --table metadata_pipeline_runs
```

---

## Example Pipeline Config (configs/customers.yaml)

```yaml
pipeline_name: customers
owner: analytics_team

source:
    type: csv
    path: data_sources/customers.csv

destination:
    schema: raw
    table: customers

schedule:
    cron: "0 */6 * * *"

load_mode: append

quality_checks:
    min_rows: 1
    not_null:
        - id
    unique:
        - id
```

---

## Metadata Tables

- metadata_pipelines: pipeline definitions, schedule, last status
- metadata_pipeline_runs: run id, pipeline name, timestamp, status, rows, exec time, error message
- metadata_watermarks: watermarks for incremental loading
- metadata_schemas: recorded schema per pipeline
- metadata_config_history: config changes over time

---

## Troubleshooting

- Docker not recognized: install Docker Desktop and restart terminal.
- airflow-init keeps restarting: ensure the init command in docker-compose.yml runs as a single command.
- Quality check failure: extracted data did not meet validation rules.
- Schema validation failure: source schema changed. To bypass:
    ```bash
    python main.py run --config configs/customers.yaml --force
    ```
- DAG not showing: regenerate DAGs and refresh Airflow UI:
    ```bash
    python main.py generate-dag --config configs/customers.yaml
    ```

---

## Implemented Tasks

Cron validation, SQL transformations, API source support, expanded tests, incremental loading, schema validation, data quality checks, duplicate pipeline detection, CLI status command, failure notifications, parameterized queries, config versioning, Airflow scheduling with Docker.

---

## Future Improvements

- Slack/email alert templates
- Additional source types
- Partitioned / batch loading
- Monitoring dashboard
- Retry and backoff strategies in Airflow tasks

---

## Author

Built as a hands-on data engineering project to simulate how real-world pipeline platforms are designed, monitored, and orchestrated.

---

If you need further adjustments (shorter README, add badges, or include examples), provide guidance.
