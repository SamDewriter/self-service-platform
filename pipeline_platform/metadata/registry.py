from __future__ import annotations

from datetime import datetime, timezone

from pipeline_platform.config_parser import PipelineConfig
from pipeline_platform.warehouse.duckdb_client import DuckDBWarehouse


class PipelineRegistry:
    def __init__(self, warehouse: DuckDBWarehouse) -> None:
        self.warehouse = warehouse

    def ensure_metadata_tables(self) -> None:
        self.warehouse.execute(
            """
            CREATE TABLE IF NOT EXISTS metadata_pipelines (
                pipeline_name VARCHAR PRIMARY KEY,
                owner VARCHAR,
                source_type VARCHAR,
                source_identifier VARCHAR,
                destination_schema VARCHAR,
                destination_table VARCHAR,
                schedule VARCHAR,
                load_mode VARCHAR,
                is_active BOOLEAN,
                created_at TIMESTAMP,
                updated_at TIMESTAMP,
                last_run_at TIMESTAMP,
                last_status VARCHAR
            )
            """
        )
        self.warehouse.execute(
            """
            CREATE TABLE IF NOT EXISTS metadata_pipeline_runs (
                run_id VARCHAR,
                pipeline_name VARCHAR,
                run_timestamp TIMESTAMP,
                status VARCHAR,
                rows_extracted BIGINT,
                rows_loaded BIGINT,
                execution_time_seconds DOUBLE,
                error_message VARCHAR
            )
            """
        )
        self.warehouse.execute(
            """
            CREATE TABLE IF NOT EXISTS metadata_config_history (
                pipeline_name VARCHAR,
                changed_at TIMESTAMP,
                field_changed VARCHAR,
                old_value VARCHAR,
                new_value VARCHAR
            )
            """
        )

    def register_pipeline(self, config: PipelineConfig) -> None:
        source_identifier = config.source.path or config.source.endpoint or "unknown"
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        new_values = {
            "owner": config.owner,
            "source_type": config.source.type,
            "source_identifier": source_identifier,
            "destination_schema": config.destination.schema,
            "destination_table": config.destination.table,
            "schedule": config.schedule.cron,
            "load_mode": config.load_mode,
        }
        existing_record = self.get_pipeline_record(config.pipeline_name)
        if existing_record:
            old_values = {
                "owner": existing_record[1],
                "source_type": existing_record[2],
                "source_identifier": existing_record[3],
                "destination_schema": existing_record[4],
                "destination_table": existing_record[5],
                "schedule": existing_record[6],
                "load_mode": existing_record[7],
            }
            self.log_config_changes(config.pipeline_name, old_values, new_values)

        existing = self.warehouse.fetch_one(
            """
            SELECT created_at, last_run_at, last_status
            FROM metadata_pipelines
            WHERE pipeline_name = ?
            """,
            [config.pipeline_name],
        )

        created_at = existing[0] if existing else now
        last_run_at = existing[1] if existing else None
        last_status = existing[2] if existing else None

        self.warehouse.execute(
            """
            INSERT OR REPLACE INTO metadata_pipelines (
                pipeline_name,
                owner,
                source_type,
                source_identifier,
                destination_schema,
                destination_table,
                schedule,
                load_mode,
                is_active,
                created_at,
                updated_at,
                last_run_at,
                last_status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                config.pipeline_name,
                config.owner,
                config.source.type,
                source_identifier,
                config.destination.schema,
                config.destination.table,
                config.schedule.cron,
                config.load_mode,
                True,
                created_at,
                now,
                last_run_at,
                last_status,
            ],
        )

    def update_last_run_status(self, pipeline_name: str, status: str) -> None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        self.warehouse.execute(
            """
            UPDATE metadata_pipelines
            SET last_run_at = ?,
                last_status = ?,
                updated_at = ?
            WHERE pipeline_name = ?
            """,
            [now, status, now, pipeline_name],
        )
    def get_pipeline_record(self, pipeline_name: str):
        return self.warehouse.fetch_one(
            """
            SELECT
                pipeline_name,
                owner,
                source_type,
                source_identifier,
                destination_schema,
                destination_table,
                schedule,
                load_mode
            FROM metadata_pipelines
            WHERE pipeline_name = ?
            """,
            [pipeline_name],
        )
    def log_config_changes(
        self,
        pipeline_name: str,
        old_values: dict[str, str | None],
        new_values: dict[str, str | None],
    ) -> None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        for field, new_value in new_values.items():
            old_value = old_values.get(field)

            if str(old_value) != str(new_value):
                self.warehouse.execute(
                    """
                    INSERT INTO metadata_config_history (
                        pipeline_name,
                        changed_at,
                        field_changed,
                        old_value,
                        new_value
                    )
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    [
                        pipeline_name,
                        now,
                        field,
                        None if old_value is None else str(old_value),
                        None if new_value is None else str(new_value),
                    ],
                )
    def get_config_history(self, pipeline_name: str):
        return self.warehouse.query(
            """
            SELECT
                pipeline_name,
                changed_at,
                field_changed,
                old_value,
                new_value
            FROM metadata_config_history
            WHERE pipeline_name = ?
            ORDER BY changed_at DESC
            """,
            [pipeline_name],
        )