from __future__ import annotations

from pipeline_platform.config_parser import PipelineConfig


DAG_TEMPLATE = '''import os
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

_PROJECT_DIR = os.getenv("PIPELINE_PROJECT_DIR", ".")

with DAG(
    dag_id="{pipeline_name}",
    start_date=datetime(2026, 1, 1),
    schedule="{schedule}",
    catchup=False,
    tags=["starter-platform", "generated"],
) as dag:
    ingest_task = BashOperator(
        task_id="ingest",
        bash_command="cd " + _PROJECT_DIR + " && python main.py run --config {config_path}",
    )
{transform_block}{quality_block}{dependency_block}
'''


def render_dag_file(config: PipelineConfig) -> str:
    config_path = f"configs/{config.pipeline_name}.yaml"

    has_transform = bool(config.transform and config.transform.sql)
    has_quality_checks = bool(config.quality_checks)

    transform_block = ""
    quality_block = ""
    dependency_block = ""

    if has_transform:
        transform_block = '''
    transform_task = BashOperator(
        task_id="transform",
        bash_command="echo Running transform stage for {pipeline_name}",
    )
'''.format(pipeline_name=config.pipeline_name)

    if has_quality_checks:
        quality_block = '''
    quality_check_task = BashOperator(
        task_id="quality_check",
        bash_command="echo Running quality check stage for {pipeline_name}",
    )
'''.format(pipeline_name=config.pipeline_name)

    if has_transform and has_quality_checks:
        dependency_block = "\n    ingest_task >> transform_task >> quality_check_task\n"
    elif has_transform:
        dependency_block = "\n    ingest_task >> transform_task\n"
    elif has_quality_checks:
        dependency_block = "\n    ingest_task >> quality_check_task\n"

    return DAG_TEMPLATE.format(
        pipeline_name=config.pipeline_name,
        schedule=config.schedule.cron,
        config_path=config_path,
        transform_block=transform_block,
        quality_block=quality_block,
        dependency_block=dependency_block,
    )
