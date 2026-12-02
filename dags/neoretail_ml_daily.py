"""DAG ML : ré-entraînement hebdomadaire du forecast + inférence batch quotidienne.

train (lundi) : MLflow tracking + promotion en registry si MAPE < 15 % et meilleur que la baseline.
predict (chaque jour, après le batch) : prévisions J+1..J+7 depuis le jour ds (--as-of) -> gold.forecast_demand -> BI
(forecast vs réalisé). Modèle servi = dernière version du registry MLflow, avec son intervalle P10-P90.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

ML_DIR = "/opt/airflow/ml"


@dag(
    dag_id="neoretail_ml_daily",
    start_date=datetime(2026, 6, 1),
    schedule="0 3 * * *",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["neoretail", "ml"],
    doc_md=__doc__,
)
def neoretail_ml_daily():
    wait_batch = ExternalTaskSensor(
        task_id="wait_for_gold",
        external_dag_id="neoretail_batch_daily",
        external_task_id="publish_docs",  # dernière tâche du batch : attend la fin complète (DuckDB mono-écrivain)
        execution_delta=timedelta(hours=1),   # batch planifié à 02:00, ML à 03:00
        mode="reschedule",
        timeout=4 * 3600,
    )
    train = BashOperator(
        task_id="train_if_monday",
        bash_command=f"if [ $(date -d {{{{ ds }}}} +%u) -eq 1 ]; then cd {ML_DIR} && python train_forecast.py; "
                     "else echo 'pas de ré-entraînement aujourd hui'; fi",
    )
    predict = BashOperator(task_id="predict_batch",
                           bash_command=f"cd {ML_DIR} && python predict_batch.py --horizon 7 --as-of {{{{ ds }}}}")
    publish = BashOperator(task_id="publish_forecast",
                           bash_command="python /opt/airflow/bi/publish_gold.py --tables forecast_demand")

    wait_batch >> train >> predict >> publish


neoretail_ml_daily()
