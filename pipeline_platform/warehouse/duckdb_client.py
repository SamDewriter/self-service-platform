from __future__ import annotations
# from sys import last_value

import duckdb
import pandas as pd
from pathlib import Path


class DuckDBWarehouse:
    def __init__(self, db_path: str = "warehouse.duckdb") -> None:
        self.db_path = db_path

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(self.db_path)

    def ensure_table_from_dataframe(self, table_name: str, dataframe: pd.DataFrame) -> None:
        with self._connect() as conn:
            conn.register("incoming_df", dataframe)
            conn.execute(f"CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM incoming_df LIMIT 0")

    def load_dataframe(self, table_name: str, dataframe: pd.DataFrame, load_mode: str) -> int:
        self.ensure_table_from_dataframe(table_name, dataframe)
        with self._connect() as conn:
            conn.register("incoming_df", dataframe)
            if load_mode == "overwrite":
                conn.execute(f"DELETE FROM {table_name}")
            conn.execute(f"INSERT INTO {table_name} SELECT * FROM incoming_df")
        return len(dataframe)

    def execute(self, sql: str, params: list | tuple | None = None) -> None:
        with self._connect() as conn:
            if params is None:
                conn.execute(sql)
            else:
                conn.execute(sql, params)

    def fetch_one(self, sql: str, params: list | tuple | None = None):
        with self._connect() as conn:
            if params is None:
                return conn.execute(sql).fetchone()
            return conn.execute(sql, params).fetchone()

    def fetch_table(self, table_name: str) -> pd.DataFrame:
        with self._connect() as conn:
            return conn.execute(f"SELECT * FROM {table_name}").fetchdf()
        
    def query(self, sql: str, params: list | tuple | None = None):
        with self._connect() as conn:
            if params is None:
                return conn.execute(sql).df()
            return conn.execute(sql, params).df()
        
    def execute_sql_file(self, path: str) -> None:
        sql_path = Path(path)
        if not sql_path.exists():
           raise FileNotFoundError(f"SQL file not found: {path}")
        sql = sql_path.read_text(encoding="utf-8")
        with self._connect() as conn:
             conn.execute(sql)

    def create_metadata_watermarks_table(self) -> None:
        with self._connect() as conn:
           conn.execute("""
               CREATE TABLE IF NOT EXISTS metadata_watermarks (
                   pipeline_name VARCHAR PRIMARY KEY,
                   incremental_key VARCHAR,
                   last_value VARCHAR,
                   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
    
    def get_watermark(self, pipeline_name: str) -> str | None:
        with self._connect() as conn:
            result = conn.execute(
                 "SELECT last_value FROM metadata_watermarks WHERE pipeline_name = ?",
                 [pipeline_name]
            ).fetchone()
            return result[0] if result else None
        
    def upsert_watermark(self, pipeline_name: str, incremental_key: str, last_value: str) -> None:
        with self._connect() as conn:
            conn.execute("""
                INSERT INTO metadata_watermarks (pipeline_name, incremental_key, last_value, updated_at)
                VALUES (?, ?, ?, now())
                ON CONFLICT(pipeline_name)
                DO UPDATE SET
                    incremental_key = excluded.incremental_key,
                    last_value = excluded.last_value,
                    updated_at = now()
            """, [pipeline_name, incremental_key, last_value])
    
    def create_metadata_schemas_table(self) -> None:
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS metadata_schemas (
                    pipeline_name VARCHAR,
                    column_name VARCHAR,
                    data_type VARCHAR,
                    recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (pipeline_name, column_name)
                )
            """)

    def get_schema_for_pipeline(self, pipeline_name: str) -> dict[str, str]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT column_name, data_type
                FROM metadata_schemas
                WHERE pipeline_name = ?
                """,
                [pipeline_name],
            ).fetchall()

        return {column_name: data_type for column_name, data_type in rows}
    
    def replace_schema_for_pipeline(self, pipeline_name: str, schema: dict[str, str]) -> None:
        with self._connect() as conn:
            conn.execute(
                "DELETE FROM metadata_schemas WHERE pipeline_name = ?",
                [pipeline_name],
            )

            for column_name, data_type in schema.items():
                conn.execute(
                    """
                    INSERT INTO metadata_schemas (pipeline_name, column_name, data_type)
                    VALUES (?, ?, ?)
                    """,
                    [pipeline_name, column_name, data_type],
                )