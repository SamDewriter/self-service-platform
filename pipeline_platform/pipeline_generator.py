from __future__ import annotations

import time
import uuid
from pathlib import Path
from duckdb import df
import pandas as pd
import os
import requests

from pipeline_platform.config_parser import PipelineConfig
from pipeline_platform.metadata.registry import PipelineRegistry
from pipeline_platform.metadata.run_logger import RunLogger
from pipeline_platform.orchestration.dag_template import render_dag_file
from pipeline_platform.sources.csv_ingestor import CSVIngestor
from pipeline_platform.sources.api_ingestor import APIIngestor
from pipeline_platform.warehouse.duckdb_client import DuckDBWarehouse

class DataQualityError(Exception):
    pass

class SchemaValidationError(Exception):
    pass

class PipelineExecutor:
    def __init__(self, warehouse: DuckDBWarehouse) -> None:
        self.warehouse = warehouse
        self.registry = PipelineRegistry(warehouse)
        self.run_logger = RunLogger(warehouse)
        self.csv_ingestor = CSVIngestor()
        self.api_ingestor = APIIngestor()

        # create metadata tables
        self.warehouse.create_metadata_watermarks_table()
        # create schema table
        self.warehouse.create_metadata_schemas_table()
    
    def _run_quality_checks(self, config: PipelineConfig, df: pd.DataFrame) -> None:
        checks = config.quality_checks
        if not checks:
            return

        if checks.min_rows is not None:
            skip_min_rows = config.source.incremental_key is not None and df.empty

            if not skip_min_rows and len(df) < checks.min_rows:
                raise DataQualityError(
                    f"Quality check failed: expected at least {checks.min_rows} rows, got {len(df)}"
                )

        if checks.not_null:
            for column in checks.not_null:
                if column not in df.columns:
                    raise DataQualityError(
                        f"Quality check failed: column '{column}' not found for not_null check"
                    )
                if df[column].isna().any():
                    raise DataQualityError(
                        f"Quality check failed: column '{column}' contains null values"
                    )

        if checks.unique:
            for column in checks.unique:
                if column not in df.columns:
                    raise DataQualityError(
                        f"Quality check failed: column '{column}' not found for unique check"
                    )
                if df[column].duplicated().any():
                    raise DataQualityError(
                        f"Quality check failed: column '{column}' contains duplicate values"
                    )

    def execute(self, config: PipelineConfig) -> None:
        self.registry.ensure_metadata_tables()
        self.registry.register_pipeline(config)

        run_id = str(uuid.uuid4())
        start = time.time()
        rows_extracted = 0
        rows_loaded = 0

        try:
            dataframe = self._extract(config)
            rows_extracted = len(dataframe)

            self._run_quality_checks(config, dataframe)
            self._validate_schema(config, dataframe, force=getattr(config, "force", False))

            rows_loaded = self._load(config, dataframe)

            incremental_key = config.source.incremental_key
            if incremental_key and not dataframe.empty:
                new_max = dataframe[incremental_key].max()
                self.warehouse.upsert_watermark(
                    config.pipeline_name,
                    incremental_key,
                    str(new_max)
                )

            if config.transform.sql:
                self.warehouse.execute_sql_file(config.transform.sql)

            duration = round(time.time() - start, 2)

            current_schema = self._dataframe_schema(dataframe)
            if current_schema:
                self.warehouse.replace_schema_for_pipeline(
                    config.pipeline_name,
                    current_schema,
                )

            self.run_logger.log_run(
                run_id=run_id,
                pipeline_name=config.pipeline_name,
                status="SUCCESS",
                rows_extracted=rows_extracted,
                rows_loaded=rows_loaded,
                execution_time_seconds=duration,
                error_message=None,
            )
            self.registry.update_last_run_status(config.pipeline_name, "SUCCESS")

        except Exception as exc:  # noqa: BLE001
            duration = round(time.time() - start, 2)

            self.run_logger.log_run(
                run_id=run_id,
                pipeline_name=config.pipeline_name,
                status="FAILED",
                rows_extracted=rows_extracted,
                rows_loaded=rows_loaded,
                execution_time_seconds=duration,
                error_message=str(exc),
            )
            self.registry.update_last_run_status(config.pipeline_name, "FAILED")

            try:
                self._send_failure_notification(config, run_id, str(exc))
            except Exception:
                pass
            
            raise

    def _extract(self, config: PipelineConfig) -> pd.DataFrame:
        if config.source.type == "csv":
            df = self.csv_ingestor.read(config.source.path)
        elif config.source.type == "api":
            df = self.api_ingestor.read(config.source.endpoint)
        else:
            raise NotImplementedError(f"Unsupported source type: {config.source.type}")

        incremental_key = config.source.incremental_key

        if incremental_key:
            if incremental_key not in df.columns:
                raise ValueError(
                    f"Incremental key '{incremental_key}' not found in source data"
                )

            last_value = self.warehouse.get_watermark(config.pipeline_name)

            if last_value is not None:
                df = df[df[incremental_key] > last_value]

        return df

    def _load(self, config: PipelineConfig, dataframe: pd.DataFrame) -> int:
        table_name = self._physical_table_name(config)
        return self.warehouse.load_dataframe(
            table_name=table_name,
            dataframe=dataframe,
            load_mode=config.load_mode,
        )

    @staticmethod
    def _physical_table_name(config: PipelineConfig) -> str:
        return f"{config.destination.schema}_{config.destination.table}"
    
    def _dataframe_schema(self, df: pd.DataFrame) -> dict[str, str]:
        return {column: str(dtype) for column, dtype in df.dtypes.items()}
    
    def _validate_schema(self, config: PipelineConfig, df: pd.DataFrame, force: bool = False) -> None:
        if force:
            return

        incoming_schema = self._dataframe_schema(df)
        stored_schema = self.warehouse.get_schema_for_pipeline(config.pipeline_name)

        if not stored_schema:
            return

        if incoming_schema != stored_schema:
            missing_columns = [col for col in stored_schema if col not in incoming_schema]
            new_columns = [col for col in incoming_schema if col not in stored_schema]
            type_changes = [
                f"{col}: expected {stored_schema[col]}, got {incoming_schema[col]}"
                for col in incoming_schema
                if col in stored_schema and incoming_schema[col] != stored_schema[col]
            ]

            details = []
            if missing_columns:
                details.append(f"Missing columns: {', '.join(missing_columns)}")
            if new_columns:
                details.append(f"New columns: {', '.join(new_columns)}")
            if type_changes:
                details.append("Type changes: " + "; ".join(type_changes))

            message = "Schema validation failed."
            if details:
                message += " " + " | ".join(details)

            raise SchemaValidationError(message)
        
    def _send_failure_notification(
        self,
        config: PipelineConfig,
        run_id: str,
        error_message: str,
    ) -> None:
        if not config.notify or not config.notify.on_failure:
            return

        webhook_url = config.notify.slack_webhook or os.getenv("SLACK_WEBHOOK_URL")
        if not webhook_url:
            return

        payload = {
            "text": (
                f"Pipeline failure alert\n"
                f"Pipeline: {config.pipeline_name}\n"
                f"Run ID: {run_id}\n"
                f"Error: {error_message}"
            )
        }

        response = requests.post(webhook_url, json=payload, timeout=10)
        response.raise_for_status()
    




def generate_dag_file(config: PipelineConfig) -> str:
    output_dir = Path("generated_dags")
    output_dir.mkdir(exist_ok=True)
    output_path = output_dir / f"{config.pipeline_name}_dag.py"
    output_path.write_text(render_dag_file(config), encoding="utf-8")
    return str(output_path)
