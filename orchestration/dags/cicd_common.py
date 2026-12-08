"""Shared settings and helper for the CI/CD quality DAGs.

Airflow does not run Spark itself. Each task asks Docker to start one
short-lived container from the pipeline image (cicd-pipeline-spark:local),
which already contains the code of the Lakehouse, Analytics and export jobs.
The container runs one step, prints its logs into Airflow, and is removed.
"""

import os
from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator

# --- Settings (set in the Airflow services of compose.orchestration.yml) ----
PIPELINE_IMAGE = os.getenv("PIPELINE_IMAGE", "cicd-pipeline-spark:local")
DOCKER_URL = os.getenv("DOCKER_URL", "tcp://docker-proxy:2375")
PIPELINE_NETWORK = os.getenv("PIPELINE_NETWORK", "ingestion_default")

# Same Maven packages as lakehouse/submit.sh + the PostgreSQL JDBC driver.
# All JARs are already inside the pipeline image (/tmp/ivy), downloaded at build time.
EXPORT_PACKAGES = ",".join([
    "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "org.postgresql:postgresql:42.7.4",
])

DEFAULT_ARGS = {
    "owner": "youssef",
    "retries": 1,                         # one automatic retry on failure
    "retry_delay": timedelta(minutes=5),
}


def spark_task(task_id, command, working_dir="/opt/lakehouse", **kwargs):
    """Return a DockerOperator that runs one pipeline step in a fresh Spark container."""
    return DockerOperator(
        api_version="auto",                # negotiate the API version with Docker
        task_id=task_id,
        image=PIPELINE_IMAGE,
        command=command,
        working_dir=working_dir,
        docker_url=DOCKER_URL,
        network_mode=PIPELINE_NETWORK,     # reach kafka, minio, postgres by name
        user="root",
        mem_limit="2g",
        mount_tmp_dir=False,               # no host temp folder (breaks on Windows)
        auto_remove="success",             # keep the container only if it failed
        environment={
            "MINIO_ENDPOINT": "http://minio:9000",
            "LAKEHOUSE_BUCKET": "cicd-lakehouse",
            "KAFKA_BOOTSTRAP_SERVERS": "kafka:19092",
            "PG_JDBC_URL": "jdbc:postgresql://postgres:5432/cicd_gold",
            "PG_USER": "gold_writer",
        },
        # Secrets: passed to the container but never displayed in the Airflow UI
        private_environment={
            "MINIO_ROOT_USER": os.getenv("MINIO_ROOT_USER", "minioadmin"),
            "MINIO_ROOT_PASSWORD": os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
            "GOLD_DB_PASSWORD": os.getenv("GOLD_DB_PASSWORD", ""),
        },
        **kwargs,                          # e.g. trigger_rule
    )


def lakehouse_step(step):
    """Bronze / Silver step from Mohamed's lakehouse/run_all.sh."""
    # One string passed to "bash -c": a list item ending in ".sh" would be read
    # by Airflow as a Jinja template file name.
    return spark_task(step, ["bash", "-c", f"/opt/lakehouse/run_all.sh --only {step}"], "/opt/lakehouse")


def analytics_step(step, task_id=None, **kwargs):
    """Gold / DORA / ML step from Kamal's analytics/run_all.sh."""
    return spark_task(task_id or step, ["bash", "-c", f"/opt/analytics/run_all.sh --only {step}"],
                      "/opt/analytics", **kwargs)


def export_postgres_task():
    """Copy the Gold tables (and ci_runs) to PostgreSQL for Grafana."""
    return spark_task(
        "export_postgres",
        [
            "/opt/spark/bin/spark-submit",
            "--master", "local[2]",
            "--driver-memory", "1g",
            "--conf", "spark.jars.ivy=/tmp/ivy",
            "--packages", EXPORT_PACKAGES,
            "/opt/orchestration/jobs/export_gold_to_postgres.py",
        ],
        "/opt/orchestration",
    )
