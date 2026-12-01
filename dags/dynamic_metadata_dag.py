"""Dynamic Airflow DAG generated from configs/pipelines.json."""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:
    DAG = None
    PythonOperator = None

from src.etl_framework.config_loader import load_configs
from src.etl_framework.engine import MetadataETLEngine


def _run_table(table_name: str) -> int:
    configs = {c.name: c for c in load_configs("configs/pipelines.json")}
    engine = MetadataETLEngine("metadata_etl.db")
    try:
        return engine.process_table(configs[table_name], run_id=datetime.utcnow().strftime("%Y%m%dT%H%M%SZ"))
    finally:
        engine.close()


if DAG is not None:
    with DAG(
        dag_id="metadata_driven_etl_dag",
        default_args={"owner": "data-engineering", "retries": 2, "retry_delay": timedelta(minutes=2)},
        schedule="@daily",
        start_date=datetime(2026, 1, 1),
        catchup=False,
    ) as dag:
        tasks = {}
        ordered_configs = load_configs("configs/pipelines.json")
        for cfg in ordered_configs:
            tasks[cfg.name] = PythonOperator(
                task_id=f"ingest_{cfg.name}",
                python_callable=_run_table,
                op_kwargs={"table_name": cfg.name},
            )
        for cfg in ordered_configs:
            for dep in cfg.depends_on:
                tasks[dep] >> tasks[cfg.name]
