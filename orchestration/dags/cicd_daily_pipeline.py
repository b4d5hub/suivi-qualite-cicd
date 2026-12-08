"""EF-10 — Daily DAG: Kafka -> Bronze -> Silver -> Gold -> PostgreSQL (for Grafana)."""

import os

import pendulum
from airflow import DAG
from airflow.decorators import task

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

    # 5. First run on a fresh platform: the ML tables do not exist yet (they are
    #    normally written by the weekly DAG), so train the model once here.
    @task.branch(task_id="check_ml_model")
    def check_ml_model():
        """Return the next task: 'verify_gold' if the ML Gold table exists, else 'ml_bootstrap'."""
        import boto3  # shipped with the Airflow image (Amazon provider)

        s3 = boto3.client(
            "s3",
            endpoint_url="http://minio:9000",
            region_name="us-east-1",       # any value works with MinIO
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
        )
        found = s3.list_objects_v2(
            Bucket="cicd-lakehouse",
            Prefix="gold/gold_ml_failure_metrics/.hoodie/",
            MaxKeys=1,
        ).get("KeyCount", 0)
        return "verify_gold" if found else "ml_bootstrap"

    branch = check_ml_model()
    ml_bootstrap = analytics_step("ml_failure", task_id="ml_bootstrap")

    # 6. Checks on all Gold tables; runs after the branch whichever path was taken
    verify_gold = analytics_step("verify_gold", trigger_rule="none_failed_min_one_success")

    # 7. Gold -> PostgreSQL, read by Grafana
    export_postgres = export_postgres_task()

    bronze >> silver >> verify_silver >> gold_metrics >> gold_dora >> branch
    branch >> ml_bootstrap >> verify_gold
    branch >> verify_gold
    verify_gold >> export_postgres
