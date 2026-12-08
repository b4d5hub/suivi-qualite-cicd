"""EF-10 — Weekly DAG: retrain the MLlib build-failure model and publish its results."""

import pendulum
from airflow import DAG

from cicd_common import DEFAULT_ARGS, analytics_step, export_postgres_task

with DAG(
    dag_id="cicd_weekly_ml_retrain",
    description="Weekly retraining of the CI - Node.js failure-prediction model (MLlib)",
    schedule="0 4 * * 1",                 # every Monday at 04:00 UTC (after the daily run)
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cicd", "weekly", "mllib"],
) as dag:
    train = analytics_step("ml_failure")          # Logistic Regression + Random Forest
    verify = analytics_step("verify_gold")        # checks AUC, predictions, keys
    export = export_postgres_task()               # new metrics/predictions -> Grafana

    train >> verify >> export