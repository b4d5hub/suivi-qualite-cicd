"""Read-only inventory of the Silver tables used to design the Gold layer.

Usage:
    spark-submit tools/inspect_silver.py
"""

import sys

from pyspark.sql import functions as F

from config import silver_path
from spark_session import get_spark


def main() -> None:
    spark = get_spark("analytics-inspect-silver")
    spark.sparkContext.setLogLevel("WARN")

    try:
        builds = spark.read.format("hudi").load(silver_path("silver_builds"))
        tests = spark.read.format("hudi").load(silver_path("silver_tests"))
        deployments = spark.read.format("hudi").load(silver_path("silver_deployments"))

        print("=" * 60)
        print("WORKFLOWS in silver_builds")
        print("=" * 60)
        for row in (
            builds.groupBy("workflow")
            .agg(
                F.count("*").alias("runs"),
                F.sum(F.when(F.col("conclusion") == "failure", 1).otherwise(0)).alias("failures"),
                F.min("started_at").alias("first_run"),
                F.max("started_at").alias("last_run"),
            )
            .orderBy(F.desc("runs"))
            .collect()
        ):
            print(
                f"  {row['workflow']!r}: runs={row['runs']}, failures={row['failures']}, "
                f"range=[{row['first_run']} .. {row['last_run']}]"
            )

        print("=" * 60)
        print("EVENTS and BRANCHES in silver_builds")
        print("=" * 60)
        builds.groupBy("event").count().orderBy(F.desc("count")).show(50, False)
        builds.groupBy("branch").count().orderBy(F.desc("count")).show(30, False)

        print("=" * 60)
        print("JOB NAMES in silver_tests (all)")
        print("=" * 60)
        for row in (
            tests.groupBy("job_name")
            .agg(
                F.count("*").alias("total"),
                F.sum(F.when(F.col("conclusion") == "success", 1).otherwise(0)).alias("success"),
                F.sum(F.when(F.col("conclusion") == "failure", 1).otherwise(0)).alias("failure"),
                F.sum(F.when(F.col("conclusion") == "skipped", 1).otherwise(0)).alias("skipped"),
                F.sum(F.when(F.col("conclusion") == "cancelled", 1).otherwise(0)).alias("cancelled"),
                F.countDistinct("head_sha").alias("commits"),
            )
            .orderBy(F.desc("total"))
            .collect()
        ):
            print(
                f"  {row['job_name']!r}: total={row['total']}, success={row['success']}, "
                f"failure={row['failure']}, skipped={row['skipped']}, cancelled={row['cancelled']}, "
                f"commits={row['commits']}"
            )

        print("=" * 60)
        print("DEPLOYMENT -> BUILD SHA JOIN COVERAGE")
        print("=" * 60)
        prd = deployments.filter(F.col("is_prd_environment") & F.col("was_successful"))
        build_shas = builds.filter(F.col("head_sha").isNotNull()).select(
            F.col("head_sha").alias("sha"),
            "started_at",
            "conclusion",
            "workflow",
            "branch",
        )
        joined = prd.join(build_shas, on="sha", how="left")
        print(f"successful prd deployments: {prd.count()}")
        print(f"deployments with at least one matching build sha: {joined.filter(F.col('started_at').isNotNull()).select('deployment_id').distinct().count()}")
        print(f"distinct deployment sha values: {prd.select('sha').distinct().count()}")
        joined.groupBy("deployment_id").count().orderBy(F.desc("count")).show(10, False)

        print("=" * 60)
        print("BUILD DURATION OVERVIEW")
        print("=" * 60)
        builds.select(
            F.expr("percentile_approx(duration_s, array(0.5,0.9,0.95,0.99), 10000)").alias("pcts"),
            F.avg("duration_s").alias("avg"),
            F.countDistinct("workflow").alias("workflows"),
        ).show(False)

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
