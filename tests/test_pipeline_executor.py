from pipeline_platform.config_parser import PipelineConfig, SourceConfig, DestinationConfig, ScheduleConfig, TransformConfig, QualityChecksConfig, NotifyConfig
from pipeline_platform.pipeline_generator import PipelineExecutor, DataQualityError, SchemaValidationError
from pipeline_platform.warehouse.duckdb_client import DuckDBWarehouse
from unittest.mock import patch
import pytest

def test_pipeline_executor_runs_and_logs_success(tmp_path):
    csv_file = tmp_path / "customers.csv"
    csv_file.write_text("id,name\n1,Ada\n2,Tobi\n", encoding="utf-8")

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="customers_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(csv_file)),
        destination=DestinationConfig(schema="raw", table="customers"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
    )

    executor.execute(config)

    raw_df = warehouse.fetch_table("raw_customers")
    runs_df = warehouse.fetch_table("metadata_pipeline_runs")
    pipelines_df = warehouse.fetch_table("metadata_pipelines")

    assert len(raw_df) == 2
    assert len(runs_df) == 1
    assert runs_df.iloc[0]["status"] == "SUCCESS"
    assert pipelines_df.iloc[0]["last_status"] == "SUCCESS"

def test_pipeline_executor_logs_failed_run_for_missing_csv(tmp_path):
    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="broken_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(tmp_path / "missing.csv")),
        destination=DestinationConfig(schema="raw", table="broken"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
    )

    with pytest.raises(FileNotFoundError):
        executor.execute(config)

    runs_df = warehouse.fetch_table("metadata_pipeline_runs")
    pipelines_df = warehouse.fetch_table("metadata_pipelines")

    assert len(runs_df) == 1
    assert runs_df.iloc[0]["status"] == "FAILED"
    assert pipelines_df.iloc[0]["last_status"] == "FAILED"

def test_pipeline_executor_incremental_loading(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text(
        "id,created_at\n1,2024-01-01\n2,2024-01-02\n",
        encoding="utf-8"
    )

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="incremental_orders",
        owner="analytics",
        source=SourceConfig(
            type="csv",
            path=str(csv_file),
            incremental_key="created_at"
        ),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="append",
        runtime_parameters={},
        transform=TransformConfig(),
    )

    executor.execute(config)

    csv_file.write_text(
        "id,created_at\n1,2024-01-01\n2,2024-01-02\n3,2024-01-03\n",
        encoding="utf-8"
    )

    executor.execute(config)

    df = warehouse.fetch_table("raw_orders")
    assert len(df) == 3

    watermark = warehouse.get_watermark("incremental_orders")
    assert watermark == "2024-01-03"

def test_pipeline_executor_passes_quality_checks(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text(
        "order_id,customer_id,created_at\n1,101,2024-01-01\n2,102,2024-01-02\n",
        encoding="utf-8"
    )

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="quality_pass",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(csv_file)),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=QualityChecksConfig(
            not_null=["order_id", "customer_id"],
            min_rows=1,
            unique=["order_id"],
        ),
    )

    executor.execute(config)

    df = warehouse.fetch_table("raw_orders")
    assert len(df) == 2

def test_pipeline_executor_fails_quality_check_for_duplicates(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text(
        "order_id,customer_id,created_at\n1,101,2024-01-01\n1,102,2024-01-02\n",
        encoding="utf-8"
    )

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="quality_fail",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(csv_file)),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=QualityChecksConfig(
            unique=["order_id"],
        ),
    )

    with pytest.raises(DataQualityError):
        executor.execute(config)

    runs_df = warehouse.fetch_table("metadata_pipeline_runs")
    assert runs_df.iloc[0]["status"] == "FAILED"

def test_schema_validation_passes_when_schema_matches(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text(
        "id,name\n1,Ada\n2,Tobi\n",
        encoding="utf-8"
    )

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="schema_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(csv_file)),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
    )

    config.force = False

    executor.execute(config)
    executor.execute(config)

    stored_schema = warehouse.get_schema_for_pipeline("schema_pipeline")
    assert stored_schema == {"id": "int64", "name": "object"}

def test_schema_validation_fails_on_column_change(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text(
        "id,name\n1,Ada\n2,Tobi\n",
        encoding="utf-8"
    )

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="schema_drift_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(csv_file)),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
    )

    config.force = False
    executor.execute(config)

    csv_file.write_text(
        "id,full_name\n1,Ada\n2,Tobi\n",
        encoding="utf-8"
    )

    with pytest.raises(SchemaValidationError):
        executor.execute(config)

def test_schema_validation_can_be_bypassed_with_force(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text(
        "id,name\n1,Ada\n2,Tobi\n",
        encoding="utf-8"
    )

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="schema_force_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(csv_file)),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
    )

    config.force = False
    executor.execute(config)

    csv_file.write_text(
        "id,full_name\n1,Ada\n2,Tobi\n",
        encoding="utf-8"
    )

    config.force = True
    executor.execute(config)

@patch("pipeline_platform.pipeline_generator.requests.post")
def test_failure_notification_sent_on_pipeline_error(mock_post, tmp_path):
    mock_post.return_value.raise_for_status.return_value = None

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="notify_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(tmp_path / "missing.csv")),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
        notify=NotifyConfig(
            on_failure=True,
            slack_webhook="https://hooks.slack.com/services/test/webhook",
        ),
    )

    config.force = False

    with pytest.raises(FileNotFoundError):
        executor.execute(config)

    mock_post.assert_called_once()
    args, kwargs = mock_post.call_args
    assert args[0] == "https://hooks.slack.com/services/test/webhook"
    assert "Pipeline: notify_pipeline" in kwargs["json"]["text"]

@patch("pipeline_platform.pipeline_generator.requests.post")
def test_notification_failure_does_not_hide_pipeline_error(mock_post, tmp_path):
    mock_post.side_effect = Exception("Webhook failed")

    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    executor = PipelineExecutor(warehouse=warehouse)

    config = PipelineConfig(
        pipeline_name="notify_fail_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path=str(tmp_path / "missing.csv")),
        destination=DestinationConfig(schema="raw", table="orders"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
        notify=NotifyConfig(
            on_failure=True,
            slack_webhook="https://hooks.slack.com/services/test/webhook",
        ),
    )

    config.force = False

    with pytest.raises(FileNotFoundError):
        executor.execute(config)