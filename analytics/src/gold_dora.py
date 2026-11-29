"""Gold layer: DORA indicators.

Writes:
- gold_dora_deployments_daily  : successful production deployments per day
                                 with 7-day and 30-day rolling counts
- gold_dora_deployments_weekly : same, aggregated by ISO week
- gold_dora_lead_time          : per-deployment approximated lead time
- gold_dora_summary            : one row per DORA / quality KPI with an
                                 availability flag

Data caveats (from Mohamed's handover + the cahier des charges):
- Only deployments with `is_prd_environment = True AND was_successful = True`
  are counted. `latest_status = 'inactive'` does NOT mean a failure.
- `first_success_at` is the real deployment success timestamp.
- Lead time is an APPROXIMATION: GitHub commit timestamps are not in Kafka, so
  we use the earliest Silver build (`started_at`) on the same `head_sha` as the
  CI start. 105 of the 144 successful prod deployments match a build.
- Change Failure Rate and MTTR are NOT computable from this dataset (only 2
  failed deployments and no incident/rollback events); they are reported with
  available=false and an explanatory note.
"""

import sys

from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from gold_common import load_silver, read_gold, write_gold
from gold_config import FLAKY_SCORE_THRESHOLD, FLAKY_MIN_EXECUTIONS, DURATION_CAP_SECONDS
from spark_session import get_spark

DEPLOYMENTS_DAILY_SQL = """
WITH succ AS (
    SELECT first_success_at
    FROM silver_deployments
    WHERE is_prd_environment = true
      AND was_successful = true
      AND first_success_at IS NOT NULL
),
bounds AS (
    SELECT MIN(CAST(first_success_at AS DATE)) AS mn,
           MAX(CAST(first_success_at AS DATE)) AS mx
    FROM succ
),
spine AS (
    SELECT CAST(day AS DATE) AS deployment_date
    FROM (SELECT explode(sequence(mn, mx, interval 1 day)) AS day FROM bounds)
),
daily AS (
    SELECT CAST(first_success_at AS DATE) AS deployment_date, COUNT(*) AS deployments
    FROM succ
    GROUP BY CAST(first_success_at AS DATE)
),
joined AS (
    SELECT s.deployment_date, COALESCE(d.deployments, 0) AS deployments
    FROM spine s LEFT JOIN daily d ON s.deployment_date = d.deployment_date
)
SELECT
    deployment_date,
    deployments,
    SUM(deployments) OVER (
        ORDER BY deployment_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS deployments_rolling_7d,
    SUM(deployments) OVER (
        ORDER BY deployment_date ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
    ) AS deployments_rolling_30d
FROM joined
"""

DEPLOYMENTS_WEEKLY_SQL = """
SELECT
    CAST(date_trunc('week', first_success_at) AS DATE) AS week_start,
    COUNT(*) AS deployments
FROM silver_deployments
WHERE is_prd_environment = true
  AND was_successful = true
  AND first_success_at IS NOT NULL
GROUP BY CAST(date_trunc('week', first_success_at) AS DATE)
"""

LEAD_TIME_SQL = """
WITH succ AS (
    SELECT deployment_id, environment, sha, first_success_at
    FROM silver_deployments
    WHERE is_prd_environment = true
      AND was_successful = true
      AND first_success_at IS NOT NULL
),
builds_by_sha AS (
    SELECT head_sha, MIN(started_at) AS ci_start_at, COUNT(*) AS matched_builds
    FROM silver_builds
    WHERE head_sha IS NOT NULL
    GROUP BY head_sha
)
SELECT
    s.deployment_id,
    s.environment,
    s.sha,
    s.first_success_at,
    b.ci_start_at,
    COALESCE(b.matched_builds, 0) AS matched_builds,
    CASE
        WHEN b.ci_start_at IS NOT NULL AND s.first_success_at >= b.ci_start_at
        THEN CAST(unix_timestamp(s.first_success_at) - unix_timestamp(b.ci_start_at) AS BIGINT)
    END AS lead_time_seconds,
    CASE
        WHEN b.ci_start_at IS NOT NULL AND s.first_success_at >= b.ci_start_at
        THEN ROUND((unix_timestamp(s.first_success_at) - unix_timestamp(b.ci_start_at)) / 3600.0, 2)
    END AS lead_time_hours,
    CASE WHEN b.ci_start_at IS NULL THEN 'no_build_match' ELSE 'sha_ci_start' END AS lead_time_method
FROM succ s
LEFT JOIN builds_by_sha b ON s.sha = b.head_sha
"""

SUMMARY_SCHEMA = StructType(
    [
        StructField("metric", StringType(), False),
        StructField("value", DoubleType(), True),
        StructField("unit", StringType(), True),
        StructField("available", BooleanType(), False),
        StructField("period_start", DateType(), True),
        StructField("period_end", DateType(), True),
        StructField("notes", StringType(), True),
    ]
)


def _metric(name, value, unit, available, period_start, period_end, notes):
    return Row(
        metric=name,
        value=(float(value) if value is not None else None),
        unit=unit,
        available=available,
        period_start=period_start,
        period_end=period_end,
        notes=notes,
    )


def main() -> None:
    print("=" * 60)
    print("GOLD DORA: deployment frequency, lead time and KPI summary")
    print("=" * 60)

    spark = get_spark("gold-dora")
    spark.sparkContext.setLogLevel("WARN")

    try:
        builds = load_silver(spark, "silver_builds")
        deployments = load_silver(spark, "silver_deployments")
        builds.createOrReplaceTempView("silver_builds")
        deployments.createOrReplaceTempView("silver_deployments")
        builds.cache()
        deployments.cache()

        deployments_daily = spark.sql(DEPLOYMENTS_DAILY_SQL)
        deployments_weekly = spark.sql(DEPLOYMENTS_WEEKLY_SQL)
        lead_time = spark.sql(LEAD_TIME_SQL)

        write_gold(spark, deployments_daily, "gold_dora_deployments_daily", "deployment_date")
        write_gold(spark, deployments_weekly, "gold_dora_deployments_weekly", "week_start")
        write_gold(spark, lead_time, "gold_dora_lead_time", "deployment_id")

        # ---- Build KPI inputs -------------------------------------------
        build_stats = builds.agg(
            F.sum(F.when(F.col("conclusion") == "success", 1).otherwise(0)).alias("successes"),
            F.sum(F.when(F.col("conclusion") == "failure", 1).otherwise(0)).alias("failures"),
            F.median(
                F.when(
                    (F.col("duration_s").isNotNull()) & (F.col("duration_s") <= DURATION_CAP_SECONDS),
                    F.col("duration_s"),
                )
            ).alias("median_duration_s"),
            F.expr(
                f"percentile_approx(CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS} "
                f"THEN duration_s END, 0.9)"
            ).alias("p90_duration_s"),
        ).collect()[0]
        successes = int(build_stats["successes"] or 0)
        failures = int(build_stats["failures"] or 0)
        build_success_rate = successes / (successes + failures) if (successes + failures) else None

        # ---- Deployment frequency inputs --------------------------------
        prd_stats = deployments.agg(
            F.sum(
                F.when(
                    (F.col("is_prd_environment") == True) & (F.col("was_successful") == True),
                    1,
                ).otherwise(0)
            ).alias("successful_prd"),
            F.min(
                F.when(
                    (F.col("is_prd_environment") == True) & (F.col("was_successful") == True),
                    F.col("first_success_at"),
                )
            ).alias("first_deploy_at"),
            F.max(
                F.when(
                    (F.col("is_prd_environment") == True) & (F.col("was_successful") == True),
                    F.col("first_success_at"),
                )
            ).alias("last_deploy_at"),
        ).collect()[0]
        successful_prd = int(prd_stats["successful_prd"] or 0)
        period_start = (
            (prd_stats["first_deploy_at"].date() if prd_stats["first_deploy_at"] else None)
        )
        period_end = (prd_stats["last_deploy_at"].date() if prd_stats["last_deploy_at"] else None)
        days_span = (
            (period_end - period_start).days + 1
            if (period_start is not None and period_end is not None)
            else None
        )
        deploy_per_day = successful_prd / days_span if days_span else None
        deploy_per_week = deploy_per_day * 7 if deploy_per_day is not None else None

        # ---- Lead time inputs -------------------------------------------
        lead_stats = lead_time.agg(
            F.count(F.col("lead_time_seconds")).alias("matched"),
            F.avg("lead_time_seconds").alias("avg_s"),
            F.expr("percentile_approx(lead_time_seconds, 0.5)").alias("median_s"),
            F.max("lead_time_seconds").alias("max_s"),
        ).collect()[0]
        matched = int(lead_stats["matched"] or 0)
        median_lead_h = (lead_stats["median_s"] / 3600.0) if lead_stats["median_s"] is not None else None
        avg_lead_h = (lead_stats["avg_s"] / 3600.0) if lead_stats["avg_s"] is not None else None

        # ---- Flaky jobs (computed by gold_metrics) -----------------------
        flaky_count = None
        try:
            flaky = read_gold(spark, "gold_flaky_jobs")
            flaky_count = flaky.filter(F.col("is_test_job") & F.col("is_flaky")).count()
        except Exception as exc:  # pragma: no cover - defensive for standalone runs
            print(f"[WARN] Could not read gold_flaky_jobs ({exc}); flaky count will be null")

        summary_rows = [
            _metric(
                "build_success_rate",
                build_success_rate,
                "ratio",
                True,
                period_start,
                period_end,
                f"success/(success+failure) over {successes + failures} completed builds; "
                "cancelled/action_required/startup_failure excluded",
            ),
            _metric(
                "build_median_duration_s",
                build_stats["median_duration_s"],
                "seconds",
                True,
                period_start,
                period_end,
                f"median duration_s, outliers > {DURATION_CAP_SECONDS}s excluded",
            ),
            _metric(
                "build_p90_duration_s",
                build_stats["p90_duration_s"],
                "seconds",
                True,
                period_start,
                period_end,
                f"p90 duration_s, outliers > {DURATION_CAP_SECONDS}s excluded",
            ),
            _metric(
                "deployment_frequency_per_day",
                deploy_per_day,
                "deployments/day",
                deploy_per_day is not None,
                period_start,
                period_end,
                f"{successful_prd} successful production deployments over {days_span} days "
                "(is_prd_environment AND was_successful)",
            ),
            _metric(
                "deployment_frequency_per_week",
                deploy_per_week,
                "deployments/week",
                deploy_per_week is not None,
                period_start,
                period_end,
                "deployment_frequency_per_day * 7",
            ),
            _metric(
                "lead_time_median_hours",
                median_lead_h,
                "hours",
                median_lead_h is not None,
                period_start,
                period_end,
                f"APPROXIMATION: first_success_at - earliest CI started_at on same sha; "
                f"{matched}/{successful_prd} deployments matched a build (commit timestamp absent)",
            ),
            _metric(
                "lead_time_avg_hours",
                avg_lead_h,
                "hours",
                avg_lead_h is not None,
                period_start,
                period_end,
                f"APPROXIMATION over {matched}/{successful_prd} matched deployments",
            ),
            _metric(
                "change_failure_rate",
                None,
                "ratio",
                False,
                period_start,
                period_end,
                "NOT AVAILABLE: only 2 failed deployments and no incident/rollback events "
                "in the GitHub deployment topics",
            ),
            _metric(
                "time_to_restore_hours",
                None,
                "hours",
                False,
                period_start,
                period_end,
                "NOT AVAILABLE: no incident/recovery events are collected from GitHub",
            ),
            _metric(
                "flaky_test_jobs",
                flaky_count,
                "jobs",
                flaky_count is not None,
                period_start,
                period_end,
                f"test-like jobs with >= {FLAKY_MIN_EXECUTIONS} executions and "
                f"flaky_score > {FLAKY_SCORE_THRESHOLD}",
            ),
        ]
        summary_df = spark.createDataFrame(summary_rows, schema=SUMMARY_SCHEMA)
        write_gold(spark, summary_df, "gold_dora_summary", "metric")

        print("\n[INFO] DORA / quality summary:")
        for row in summary_df.orderBy("metric").collect():
            value = "n/a" if row["value"] is None else f"{row['value']:.4f}"
            print(
                f"  {row['metric']}: {value} {row['unit']} "
                f"(available={row['available']})"
            )

        print("\n[INFO] Deployment frequency (weekly):")
        for row in deployments_weekly.orderBy("week_start").collect():
            print(f"  {row['week_start']}: {row['deployments']} deployments")

        builds.unpersist()
        deployments.unpersist()

    except Exception as exc:
        print(f"[ERROR] gold_dora job failed: {exc}")
        spark.stop()
        sys.exit(1)

    spark.stop()
    print("GOLD_DORA COMPLETED SUCCESSFULLY")
    sys.exit(0)


if __name__ == "__main__":
    main()
