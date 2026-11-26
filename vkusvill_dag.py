"""DAG «vkusvill_app_metrics_dag»: пересборка витрины метрик мобильного приложения.

extract_raw -> validate_and_clean -> build_sessions -> build_marts -> export_for_datalens -> publish_to_postgres -> log_success
Расписание: раз в час. DataLens обновляет дашборд с тем же интервалом (см. README).
На MVP источник - два локальных CSV (заглушка), которые DAG перезагружает при каждом запуске; витрина пересобирается с нуля,
поэтому повторный запуск безопасен. Для реального источника меняется только шаг extract_raw.
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

try:                                   # Airflow 3.x
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:                    # Airflow 2.x
    from airflow import DAG
    from airflow.operators.python import PythonOperator

sys.path.insert(0, str(Path(__file__).resolve().parent))
import vkusvill_pipeline as vp

with DAG(
    dag_id="vkusvill_app_metrics_dag",
    description="Сырые события и заказы -> проверки -> сессии -> витрины -> CSV/PostgreSQL для дашборда DataLens",
    start_date=datetime(2026, 11, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["homework", "vkusvill"],
) as dag:
    tasks = [PythonOperator(task_id=f.__name__, python_callable=f) for f in vp.STEPS]
    for a, b in zip(tasks, tasks[1:]):
        a >> b
