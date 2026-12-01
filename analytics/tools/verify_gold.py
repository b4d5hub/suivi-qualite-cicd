"""Read-only verification of the Gold Hudi tables produced by the analytics jobs.

Usage:
    spark-submit tools/verify_gold.py
"""

import sys

from pyspark.sql import functions as F

from gold_common import read_gold
from spark_session import get_spark

EXPECTED_TABLES = [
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

REQUIRED_SUMMARY_METRICS = {
    "build_success_rate",
    "deployment_frequency_per_day",
    "deployment_frequency_per_week",
    "lead_time_median_hours",
    "change_failure_rate",
    "time_to_restore_hours",
    "flaky_test_jobs",
}


def check(condition: bool, label: str, detail: str = "") -> bool:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {label}{(' -> ' + detail) if detail else ''}")
    return condition


def main() -> None:
    spark = get_spark("analytics-verify-gold")
    spark.sparkContext.setLogLevel("WARN")
    ok = True

    try:
        # ---- Build success -------------------------------------------------
        summary = read_gold(spark, "gold_build_workflow_summary")
        total_success = summary.agg(F.sum("successes")).first()[0]
        total_failure = summary.agg(F.sum("failures")).first()[0]
        total_completed = total_success + total_failure
        ok &= check(
            total_success == 5857 and total_failure == 808,
            "gold_build_workflow_summary success/failure totals match Silver",
            f"success={total_success}, failure={total_failure}, rate={total_success / total_completed:.4f}",
        )
        ok &= check(
            summary.filter(F.col("workflow") == "CI - Node.js").count() == 1,
            "gold_build_workflow_summary has one row per workflow",
        )

        daily = read_gold(spark, "gold_build_success_daily")
        ok &= check(daily.count() > 0, "gold_build_success_daily is populated", f"rows={daily.count()}")
        ok &= check(
            daily.select("run_date", "workflow").distinct().count() == daily.count(),
            "gold_build_success_daily keys (run_date, workflow) are unique",
        )

        duration = read_gold(spark, "gold_build_duration_daily")
        ok &= check(
            duration.count() > 0, "gold_build_duration_daily is populated", f"rows={duration.count()}"
        )

        # ---- Flaky jobs ----------------------------------------------------
        flaky = read_gold(spark, "gold_flaky_jobs")
        ok &= check(flaky.count() == 73, "gold_flaky_jobs covers 73 distinct job names", f"rows={flaky.count()}")
        ok &= check(
            flaky.select("job_name").distinct().count() == flaky.count(),
            "gold_flaky_jobs keys (job_name) are unique",
        )
        flagged = flaky.filter(F.col("is_flaky"))
        ok &= check(
            flagged.count() > 0,
            "gold_flaky_jobs flags at least one flaky job",
            f"flaky_jobs={flagged.count()} (test-like={flagged.filter('is_test_job').count()})",
        )
        ok &= check(
            flaky.filter(
                (F.col("executions_considered") >= 20) & (F.col("flaky_score") > 0.05)
            ).count()
            == flagged.count(),
            "gold_flaky_jobs is_flaky follows the >=20 executions / >0.05 score rule",
        )
        print("       Top test-like jobs by flaky score:")
        for row in (
            flaky.filter(F.col("is_test_job"))
            .orderBy(F.desc("flaky_score"), F.desc("mixed_commits"))
            .limit(5)
            .collect()
        ):
            print(
                f"       {row['job_name']!r}: score={row['flaky_score']}, "
                f"executions={row['executions_considered']}, mixed_commits={row['mixed_commits']}, "
                f"is_flaky={row['is_flaky']}"
            )

        # ---- DORA ----------------------------------------------------------
        dep_daily = read_gold(spark, "gold_dora_deployments_daily")
        dep_weekly = read_gold(spark, "gold_dora_deployments_weekly")
        lead = read_gold(spark, "gold_dora_lead_time")
        ok &= check(
            dep_daily.agg(F.sum("deployments")).first()[0] == 144,
            "gold_dora_deployments_daily sums to 144 successful prod deployments",
        )
        ok &= check(
            dep_weekly.agg(F.sum("deployments")).first()[0] == 144,
            "gold_dora_deployments_weekly sums to 144 successful prod deployments",
        )
        ok &= check(
            lead.count() == 144,
            "gold_dora_lead_time has one row per successful prod deployment",
            f"rows={lead.count()}",
        )
        matched = lead.filter(F.col("lead_time_seconds").isNotNull()).count()
        ok &= check(
            matched > 0,
            "gold_dora_lead_time has approximated lead times",
            f"{matched}/144 deployments matched a build",
        )
        ok &= check(
            lead.filter(F.col("lead_time_seconds") < 0).count() == 0,
            "gold_dora_lead_time has no negative lead times",
        )

        dora_summary = read_gold(spark, "gold_dora_summary")
        metrics = {r["metric"] for r in dora_summary.select("metric").collect()}
        missing = REQUIRED_SUMMARY_METRICS - metrics
        ok &= check(not missing, "gold_dora_summary contains all required metrics", f"missing={sorted(missing)}")
        cfr = dora_summary.filter(F.col("metric") == "change_failure_rate").first()
        mttr = dora_summary.filter(F.col("metric") == "time_to_restore_hours").first()
        ok &= check(
            cfr is not None and cfr["available"] is False and cfr["value"] is None,
            "change_failure_rate correctly marked not available",
        )
        ok &= check(
            mttr is not None and mttr["available"] is False and mttr["value"] is None,
            "time_to_restore_hours correctly marked not available",
        )

        # ---- ML ------------------------------------------------------------
        metrics_df = read_gold(spark, "gold_ml_failure_metrics")
        ok &= check(
            metrics_df.count() == 2,
            "gold_ml_failure_metrics has logistic_regression and random_forest",
            f"rows={metrics_df.count()}",
        )
        for row in metrics_df.orderBy("model_name").collect():
            ok &= check(
                row["auc"] is not None and 0.0 <= row["auc"] <= 1.0,
                f"{row['model_name']} AUC is valid",
                f"AUC={row['auc']:.4f}, accuracy={row['accuracy']:.4f}, "
                f"precision={row['precision']:.4f}, recall={row['recall']:.4f}",
            )
        best_auc = metrics_df.agg(F.max("auc")).first()[0]
        if best_auc is not None and best_auc >= 0.70:
            print(f"[PASS] Best model AUC {best_auc:.4f} meets the target >= 0.70")
        else:
            print(f"[WARN] Best model AUC {best_auc} is below the target 0.70")

        predictions = read_gold(spark, "gold_ml_failure_predictions")
        ok &= check(
            predictions.count() > 0,
            "gold_ml_failure_predictions is populated",
            f"rows={predictions.count()}",
        )
        ok &= check(
            predictions.select("model_name", "run_id", "run_attempt").distinct().count()
            == predictions.count(),
            "gold_ml_failure_predictions keys are unique",
        )

        # ---- Table presence ------------------------------------------------
        for table in EXPECTED_TABLES:
            df = read_gold(spark, table)
            ok &= check(df.count() > 0, f"{table} exists and is non-empty", f"rows={df.count()}")

    finally:
        spark.stop()

    print("\n" + "=" * 60)
    if ok:
        print("ALL GOLD VERIFICATION CHECKS PASSED")
        sys.exit(0)
    print("GOLD VERIFICATION FAILED")
    sys.exit(1)


if __name__ == "__main__":
    main()
