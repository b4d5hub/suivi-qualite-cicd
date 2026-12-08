"""Export the Gold Hudi tables (MinIO) to PostgreSQL so Grafana can read them.

Why: Grafana cannot read Hudi files. This job copies every Gold table into the
`cicd_gold` database, plus one run-level table (`ci_runs`) needed by the
EF-12 alert (success rate of "CI - Node.js" on main over 24 h).

Idempotent: each table is overwritten with mode("overwrite") + truncate=true,
so re-running the job gives the same result and keeps the table (and the
read-only grants given to grafana_reader).
"""

import os
import sys

from gold_common import load_silver, read_gold
from spark_session import get_spark

# --- PostgreSQL connection (values come from the compose file / .env) -------
PG_URL = os.getenv("PG_JDBC_URL", "jdbc:postgresql://postgres:5432/cicd_gold")
PG_PROPS = {
    "user": os.getenv("PG_USER", "gold_writer"),
    "password": os.environ["GOLD_DB_PASSWORD"],  # required, no default
    "driver": "org.postgresql.Driver",
}

# --- The 10 Gold tables produced by the analytics module (Kamal) ------------
GOLD_TABLES = [
    "gold_build_success_daily",
    "gold_build_workflow_summary",
    "gold_build_duration_daily",
    "gold_flaky_jobs",
    "gold_dora_deployments_daily",
    "gold_dora_deployments_weekly",
    "gold_dora_lead_time",
    "gold_dora_summary",
    "gold_ml_failure_metrics",
    "gold_ml_failure_predictions",
]

# Run-level columns kept for the alert and for drill-down panels in Grafana.
CI_RUNS_COLUMNS = [
    "run_id", "run_attempt", "workflow", "event", "branch", "head_sha",
    "conclusion", "created_at", "started_at", "duration_s",
]


def write_postgres(df, table):
    """Replace the content of a PostgreSQL table with `df`, then return its row count."""
    (
        df.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", table)
        .option("truncate", "true")  # overwrite = TRUNCATE + INSERT, not DROP + CREATE
        .options(**PG_PROPS)
        .mode("overwrite")
        .save()
    )
    # Read the count back from PostgreSQL to prove the copy is complete.
    counted = (
        df.sparkSession.read.format("jdbc")
        .option("url", PG_URL)
        .option("query", f"SELECT COUNT(*) AS n FROM {table}")
        .options(**PG_PROPS)
        .load()
        .first()["n"]
    )
    return counted


def main():
    spark = get_spark("export-gold-to-postgres")
    spark.sparkContext.setLogLevel("WARN")

    # Each item: (PostgreSQL table name, DataFrame to export)
    exports = [(t, read_gold(spark, t)) for t in GOLD_TABLES]
    exports.append(("ci_runs", load_silver(spark, "silver_builds").select(*CI_RUNS_COLUMNS)))

    errors = []
    for table, df in exports:
        expected = df.count()
        written = write_postgres(df, table)
        status = "OK" if written == expected else "MISMATCH"
        print(f"[{status}] {table:32s} source={expected:>6} postgres={written:>6}")
        if written != expected or expected == 0:
            errors.append(table)

    spark.stop()
    if errors:
        print(f"[ERROR] Export failed for: {', '.join(errors)}", file=sys.stderr)
        sys.exit(1)  # non-zero exit code -> the Airflow task will be marked failed
    print(f"[DONE] {len(exports)} tables exported to {PG_URL}")


if __name__ == "__main__":
    main()