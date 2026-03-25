# 🚀 Self-Service Data Pipeline Platform

> A production-style, config-driven data engineering platform for building, validating, and orchestrating pipelines using DuckDB and Apache Airflow.

---

## 📸 Preview

### Airflow DAGs
![Airflow DAGs](./docs/airflow-dags.png)

### Pipeline Graph
![Pipeline Graph](./docs/airflow-graph.png)

---

## ⚡ Key Highlights

- ⚙️ Config-driven pipelines (YAML)
- 🔄 Incremental loading with watermark tracking
- 🧪 Built-in data quality validation
- 📊 Metadata tracking & observability
- 🐳 Fully dockerized Airflow orchestration
- 🧱 Modular and scalable architecture

---

## 🏗️ Architecture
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
     CSV/API Ingest Transform (SQL) Quality Checks
    |                |                      |
    -----------------------------------------
                    |
                    v
            +----------------------+
            | DuckDB Warehouse |
            +----------------------+
            |
            v
            +----------------------+
            | Metadata Logging |
            +----------------------+
            |
            v
            +----------------------+
            | Airflow DAGs |
            +----------------------+

---

## 🗂️ Project Structure
configs/ # Pipeline configs (YAML)
data_sources/ # Raw data inputs
generated_dags/ # Auto-generated DAGs

pipeline_platform/
sources/ # Ingestion (CSV, API)
warehouse/ # DuckDB client
metadata/ # Registry & logging
orchestration/ # DAG generation
validator.py # Config validation
config_parser.py # YAML parsing
pipeline_generator.py # Execution engine

tests/ # Unit tests (pytest)

main.py # CLI entry point
docker-compose.yml # Airflow setup
Dockerfile.airflow # Airflow image

---

## ⚙️ Features

### 🔹 Pipeline Execution
- Run pipelines via CLI
- Supports CSV & API ingestion
- Incremental processing via watermark

---

### 🔹 Data Quality Checks
- Minimum row validation
- Not-null enforcement
- Uniqueness constraints
- Pipeline fails automatically on violation

---

### 🔹 Metadata Tracking
- Pipeline registry
- Run history logging
- Execution metrics
- Error tracking

---

### 🔹 Transformation Layer
- SQL-based transformations
- Executed post-ingestion

---

### 🔹 Airflow Orchestration
- DAGs generated automatically
- Task-based workflow:

ingest → transform → quality_check


---

## 🚀 Getting Started

### 1. Clone repository

```bash
git clone https://github.com/your-username/self-service-data-platform.git
cd self-service-data-platform

2. Setup environment
    python -m venv .venv
    source .venv/bin/activate   # Windows: .venv\Scripts\activate
    pip install -r requirements.txt

3. Run pipeline
   python main.py run --config configs/customers.yaml

4. Run all pipelines
   python main.py run --config configs/customers.yaml

5. Inspect metadata
   python main.py show-table --table metadata_pipeline_runs

🧾 Example Pipeline Config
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
    not_null: ["id"]
    unique: ["id"]

🐳 Airflow Setup
Start services
   docker compose up --build -d

Access UI
   http://localhost:8080
   
   Login:
     username: admin
     password: admin

Generate DAG
  python main.py generate-dag --config configs/customers.yaml

📊 Metadata Tables
metadata_pipelines

Tracks:

    pipeline configuration
    schedule
    last run status
    metadata_pipeline_runs

Tracks:

    execution history
    success/failure
    rows processed
    execution time
    errors

🧪 Testing

    Run all tests:

        pytest

✔ Covers:

    Config validation
    Ingestion
    Execution
    Metadata tracking

⚠️ Common Issues
    Docker not recognized
    Install Docker Desktop and restart terminal.

Airflow restarting loop
    Fix multi-line command in docker-compose.

DuckDB timestamp error
    Use:
       CURRENT_TIMESTAMP
    (not with brackets)

Quality check failure
    Means your dataset failed validation (e.g. empty data).

📈 What This Project Demonstrates
        End-to-end ETL pipeline design
        Config-driven architecture
        Data validation strategies
        Metadata & observability systems
        Workflow orchestration with Airflow
        Docker-based deployment

🔮 Future Improvements
        Alerting (Slack / Email)
        Web UI dashboard
        More connectors (S3, databases)
        Retry & failure handling
        Partitioned data pipelines

👨‍💻 Author

        Built as a real-world data engineering project to simulate production systems.

⭐ Final Thought
    This project reflects how modern data platforms are built:
        Config-driven pipelines
        Validation-first approach
        Strong metadata tracking
        Scalable orchestration