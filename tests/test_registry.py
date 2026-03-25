from pipeline_platform.config_parser import PipelineConfig, SourceConfig, DestinationConfig, ScheduleConfig, TransformConfig
from pipeline_platform.metadata.registry import PipelineRegistry
from pipeline_platform.warehouse.duckdb_client import DuckDBWarehouse

def test_register_pipeline_upserts_record(tmp_path):
    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    registry = PipelineRegistry(warehouse)
    registry.ensure_metadata_tables()

    config = PipelineConfig(
        pipeline_name="customers_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path="customers.csv"),
        destination=DestinationConfig(schema="raw", table="customers"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
    )

    registry.register_pipeline(config)
    registry.register_pipeline(config)

    df = warehouse.fetch_table("metadata_pipelines")
    assert len(df) == 1
    assert df.iloc[0]["pipeline_name"] == "customers_pipeline"

def test_update_last_run_status_updates_record(tmp_path):
    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    registry = PipelineRegistry(warehouse)
    registry.ensure_metadata_tables()

    config = PipelineConfig(
        pipeline_name="customers_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path="customers.csv"),
        destination=DestinationConfig(schema="raw", table="customers"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
    )

    registry.register_pipeline(config)
    registry.update_last_run_status("customers_pipeline", "SUCCESS")

    df = warehouse.fetch_table("metadata_pipelines")
    assert df.iloc[0]["last_status"] == "SUCCESS"

def test_register_pipeline_allows_single_quote_in_name(tmp_path):
    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    registry = PipelineRegistry(warehouse)
    registry.ensure_metadata_tables()

    config = PipelineConfig(
        pipeline_name="o'reilly_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path="customers.csv"),
        destination=DestinationConfig(schema="raw", table="customers"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
    )

    registry.register_pipeline(config)

    df = warehouse.fetch_table("metadata_pipelines")
    assert df.iloc[0]["pipeline_name"] == "o'reilly_pipeline"

def test_config_history_logs_changes(tmp_path):
    db_path = tmp_path / "test.duckdb"
    warehouse = DuckDBWarehouse(db_path=str(db_path))
    registry = PipelineRegistry(warehouse)
    registry.ensure_metadata_tables()

    config1 = PipelineConfig(
        pipeline_name="history_pipeline",
        owner="analytics",
        source=SourceConfig(type="csv", path="customers.csv"),
        destination=DestinationConfig(schema="raw", table="customers"),
        schedule=ScheduleConfig(cron="0 0 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
        notify=None,
    )

    config2 = PipelineConfig(
        pipeline_name="history_pipeline",
        owner="analytics_team",
        source=SourceConfig(type="csv", path="customers.csv"),
        destination=DestinationConfig(schema="raw", table="customers"),
        schedule=ScheduleConfig(cron="0 6 * * *"),
        load_mode="overwrite",
        runtime_parameters={},
        transform=TransformConfig(),
        quality_checks=None,
        notify=None,
    )

    registry.register_pipeline(config1)
    registry.register_pipeline(config2)

    history_df = registry.get_config_history("history_pipeline")

    assert not history_df.empty
    assert "owner" in history_df["field_changed"].values or "schedule" in history_df["field_changed"].values