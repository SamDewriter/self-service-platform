from __future__ import annotations

import argparse
from pathlib import Path

from pipeline_platform.config_parser import load_pipeline_config
from pipeline_platform.metadata.registry import PipelineRegistry
from pipeline_platform.pipeline_generator import PipelineExecutor, generate_dag_file
from pipeline_platform.warehouse.duckdb_client import DuckDBWarehouse


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Self-Service Data Pipeline Platform")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="Run a single pipeline config")
    run_parser.add_argument("--config", required=True, help="Path to YAML config")
    run_parser.add_argument(
    "--force",
    action="store_true",
    help="Bypass schema validation",
    )

    run_all_parser = subparsers.add_parser("run-all", help="Run all pipeline configs in a directory")
    run_all_parser.add_argument("--config-dir", required=True, help="Directory containing YAML configs")

    dag_parser = subparsers.add_parser("generate-dag", help="Generate DAG stub from config")
    dag_parser.add_argument("--config", required=True, help="Path to YAML config")

    show_parser = subparsers.add_parser("show-table", help="Show table contents from DuckDB")
    show_parser.add_argument("--table", required=True, help="Table name to inspect")

    subparsers.add_parser("status", help="Show pipeline status summary")
    
    history_parser = subparsers.add_parser(
        "config-history",
        help="Show config change history for a pipeline",
    )
    history_parser.add_argument("--pipeline", required=True, help="Pipeline name")
    
    return parser

def detect_duplicate_destinations(configs: list) -> None:
    destination_map: dict[str, list[str]] = {}

    for config in configs:
        destination_key = f"{config.destination.schema}.{config.destination.table}"
        destination_map.setdefault(destination_key, []).append(config.pipeline_name)

    conflicts = {
        destination: pipelines
        for destination, pipelines in destination_map.items()
        if len(pipelines) > 1
    }

    if conflicts:
        lines = ["Duplicate destination tables found:"]
        for destination, pipelines in conflicts.items():
            lines.append(f"{destination}: {', '.join(pipelines)}")
        raise ValueError("\n".join(lines))
    
def show_pipeline_status(warehouse: DuckDBWarehouse) -> None:
    query = """
        WITH run_stats AS (
            SELECT
                pipeline_name,
                COUNT(*) AS total_runs,
                SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failure_count
            FROM metadata_pipeline_runs
            GROUP BY pipeline_name
        ),
        latest_runs AS (
            SELECT
                pipeline_name,
                status AS last_status,
                error_message AS last_error,
                run_timestamp AS last_run_time,
                ROW_NUMBER() OVER (
                    PARTITION BY pipeline_name
                    ORDER BY run_timestamp DESC
                ) AS rn
            FROM metadata_pipeline_runs
        )
        SELECT
            p.pipeline_name,
            p.owner,
            p.schedule,
            lr.last_run_time,
            lr.last_status,
            rs.total_runs,
            rs.failure_count,
            lr.last_error
        FROM metadata_pipelines p
        LEFT JOIN run_stats rs
            ON p.pipeline_name = rs.pipeline_name
        LEFT JOIN latest_runs lr
            ON p.pipeline_name = lr.pipeline_name
        AND lr.rn = 1
        ORDER BY p.pipeline_name
    """

    df = warehouse.query(query)

    if df.empty:
        print("No pipeline status available.")
        return

    for _, row in df.iterrows():
        print(f"Pipeline: {row['pipeline_name']}")
        print(f"Owner: {row['owner']}")
        print(f"Schedule: {row['schedule']}")
        print(f"Last Run: {row['last_run_time']}")
        print(f"Last Status: {row['last_status']}")
        print(f"Total Runs: {row['total_runs']}")
        print(f"Failure Count: {row['failure_count']}")
        print(f"Last Error: {row['last_error']}")
        print("-" * 40)

def show_config_history(warehouse: DuckDBWarehouse, pipeline_name: str) -> None:
    registry = PipelineRegistry(warehouse)
    registry.ensure_metadata_tables()

    df = registry.get_config_history(pipeline_name)

    if df.empty:
        print(f"No config history found for pipeline '{pipeline_name}'.")
        return

    print(df.to_string(index=False))

def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    warehouse = DuckDBWarehouse(db_path="warehouse.duckdb")

    if args.command == "run":
        config = load_pipeline_config(args.config)
        config.force = args.force
        executor = PipelineExecutor(warehouse=warehouse)
        executor.execute(config)
        print(f"Pipeline '{config.pipeline_name}' executed successfully.")

    elif args.command == "run-all":
        executor = PipelineExecutor(warehouse=warehouse)

        configs = [
            load_pipeline_config(str(config_path))
            for config_path in sorted(Path(args.config_dir).glob("*.yaml"))
        ]

        detect_duplicate_destinations(configs)

        for config in configs:
            executor.execute(config)
            print(f"Executed: {config.pipeline_name}")

    elif args.command == "generate-dag":
        config = load_pipeline_config(args.config)
        output_path = generate_dag_file(config)
        print(f"Generated DAG file: {output_path}")

    elif args.command == "show-table":
        print(warehouse.fetch_table(args.table).to_string(index=False))

    elif args.command == "status":
        show_pipeline_status(warehouse)

    elif args.command == "config-history":
        show_config_history(warehouse, args.pipeline)


if __name__ == "__main__":
    main()
