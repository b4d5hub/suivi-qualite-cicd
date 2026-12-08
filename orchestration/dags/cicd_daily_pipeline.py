"""EF-10 — Daily DAG: Kafka -> Bronze -> Silver -> Gold -> PostgreSQL (for Grafana)."""

import pendulum
from airflow import DAG

from cicd_common import DEFAULT_ARGS, analytics_step, export_postgres_task, lakehouse_step

with DAG(
    dag_id="cicd_daily_pipeline",
    description="Daily CI/CD quality indicators: Bronze, Silver, Gold, DORA, export to PostgreSQL",
    schedule="0 2 * * *",                 # every day at 02:00 UTC
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,                        # do not replay the missed days since start_date
    max_active_runs=1,                    # never two pipelines at the same time
    max_active_tasks=1,                   # one Spark container at a time (16 GB laptop)
    default_args=DEFAULT_ARGS,
    tags=["cicd", "daily"],
) as dag:
    # 1. New Kafka messages -> Bronze (Spark streaming, availableNow + checkpoint)
    bronze = lakehouse_step("bronze_ingest")

    # 2. Bronze -> the 3 Silver Hudi tables (independent of each other)
    silver = [
        lakehouse_step("silver_builds"),
        lakehouse_step("silver_tests"),
        lakehouse_step("silver_deployments"),
    ]

    # 3. Data-quality checks on Silver
    verify_silver = lakehouse_step("verify_silver")

    # 4. Silver -> Gold indicators (success rate, durations, flaky jobs, DORA)
    gold_metrics = analytics_step("gold_metrics")
    gold_dora = analytics_step("gold_dora")
    verify_gold = analytics_step("verify_gold")

    # 5. Gold -> PostgreSQL, read by Grafana
    export_postgres = export_postgres_task()

    bronze >> silver >> verify_silver >> gold_metrics >> gold_dora >> verify_gold >> export_postgres