"""Gold layer: MLlib build-failure prediction for `CI - Node.js`.

Binary classification: will a build succeed (0) or fail (1)?

Features (cahier des charges section 8):
- event type: push vs pull_request (pull_request/pull_request_target = 1)
- branch: main vs other
- hour of day and day of week of the run
- previous run result (lag of the label)
- failure rate over the previous 10 runs

Models: Logistic Regression, then Random Forest for comparison.
Split: oldest 80% for training, newest 20% for testing (chronological).
Metrics: AUC, accuracy, precision, recall, F1 (positive class = failure).

Outputs (Hudi, s3a://cicd-lakehouse/gold/):
- gold_ml_failure_metrics
- gold_ml_failure_predictions (held-out test set, both models)
"""

import sys

from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from gold_common import load_silver, write_gold
from gold_config import ML_WORKFLOW
from spark_session import get_spark

FEATURES = [
    "event_is_pr",
    "branch_is_main",
    "hour_of_day",
    "day_of_week",
    "prev_label",
    "failure_rate_last_10",
]

TRAIN_FRACTION = 0.8

METRICS_SCHEMA = StructType(
    [
        StructField("model_name", StringType(), False),
        StructField("workflow", StringType(), False),
        StructField("train_rows", LongType(), True),
        StructField("test_rows", LongType(), True),
        StructField("auc", DoubleType(), True),
        StructField("accuracy", DoubleType(), True),
        StructField("precision", DoubleType(), True),
        StructField("recall", DoubleType(), True),
        StructField("f1", DoubleType(), True),
        StructField("positive_rate_test", DoubleType(), True),
        StructField("baseline_accuracy", DoubleType(), True),
        StructField("threshold", DoubleType(), True),
        StructField("feature_list", StringType(), True),
        StructField("trained_at", TimestampType(), True),
    ]
)


def build_dataset(spark):
    builds = load_silver(spark, "silver_builds")
    node = (
        builds.filter(F.col("workflow") == ML_WORKFLOW)
        .filter(F.col("conclusion").isin("success", "failure"))
        .filter(F.col("started_at").isNotNull() | F.col("created_at").isNotNull())
        .withColumn("label", F.when(F.col("conclusion") == "failure", 1).otherwise(0))
        .withColumn("event_time", F.coalesce(F.col("started_at"), F.col("created_at")))
    )

    order = Window.orderBy("event_time", "run_id", "run_attempt")
    rate_window = Window.orderBy("event_time", "run_id", "run_attempt").rowsBetween(-10, -1)

    return (
        node.withColumn("prev_label", F.lag("label", 1).over(order))
        .withColumn("failure_rate_last_10", F.avg("label").over(rate_window))
        .withColumn(
            "event_is_pr",
            F.when(F.col("event").isin("pull_request", "pull_request_target"), 1).otherwise(0),
        )
        .withColumn(
            "branch_is_main",
            F.when(F.col("branch") == "main", 1).otherwise(0),
        )
        .withColumn("hour_of_day", F.hour("event_time"))
        .withColumn("day_of_week", F.dayofweek("event_time"))
        .withColumn("prev_label", F.coalesce(F.col("prev_label"), F.lit(0)))
        .withColumn(
            "failure_rate_last_10",
            F.coalesce(F.col("failure_rate_last_10"), F.lit(0.0)),
        )
        .select(
            "run_id",
            "run_attempt",
            "event_time",
            "event",
            "branch",
            "label",
            *FEATURES,
        )
        .dropna(subset=FEATURES)
    )


def evaluate_predictions(pred, model_name, train_rows, test_rows):
    total = pred.count()
    tp = pred.filter((F.col("label") == 1) & (F.col("prediction") == 1.0)).count()
    tn = pred.filter((F.col("label") == 0) & (F.col("prediction") == 0.0)).count()
    fp = pred.filter((F.col("label") == 0) & (F.col("prediction") == 1.0)).count()
    fn = pred.filter((F.col("label") == 1) & (F.col("prediction") == 0.0)).count()

    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    accuracy = (tp + tn) / total if total else 0.0
    positive_rate = (tp + fn) / total if total else 0.0
    baseline_accuracy = max(positive_rate, 1 - positive_rate) if total else 0.0

    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    )
    auc = evaluator.evaluate(pred) if total else 0.0

    print(
        f"[{model_name}] test_rows={total}, TP={tp}, TN={tn}, FP={fp}, FN={fn}, "
        f"AUC={auc:.4f}, accuracy={accuracy:.4f}, precision={precision:.4f}, "
        f"recall={recall:.4f}, f1={f1:.4f}, baseline_accuracy={baseline_accuracy:.4f}"
    )

    return {
        "model_name": model_name,
        "workflow": ML_WORKFLOW,
        "train_rows": int(train_rows),
        "test_rows": int(test_rows),
        "auc": float(auc),
        "accuracy": float(accuracy),
        "precision": float(precision),
        "recall": float(recall),
        "f1": float(f1),
        "positive_rate_test": float(positive_rate),
        "baseline_accuracy": float(baseline_accuracy),
        "threshold": 0.5,
        "feature_list": ",".join(FEATURES),
        "trained_at": None,
    }


def main() -> None:
    print("=" * 60)
    print(f"GOLD ML: build failure prediction for workflow '{ML_WORKFLOW}'")
    print("=" * 60)

    spark = get_spark("gold-ml-failure")
    spark.sparkContext.setLogLevel("WARN")

    try:
        dataset = build_dataset(spark).cache()
        total = dataset.count()
        print(f"[INFO] ML dataset rows (success/failure only): {total}")
        if total < 50:
            raise RuntimeError(f"Not enough rows to train a model (found {total})")

        train_n = int(total * TRAIN_FRACTION)
        split_window = Window.orderBy("event_time", "run_id", "run_attempt")
        dataset = dataset.withColumn("_rn", F.row_number().over(split_window))
        train_df = dataset.filter(F.col("_rn") <= train_n).drop("_rn").cache()
        test_df = dataset.filter(F.col("_rn") > train_n).drop("_rn").cache()
        train_rows = train_df.count()
        test_rows = test_df.count()
        print(f"[INFO] chronological split -> train={train_rows}, test={test_rows}")

        assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")

        models = {
            "logistic_regression": LogisticRegression(
                labelCol="label",
                featuresCol="features",
                maxIter=100,
                regParam=0.01,
            ),
            "random_forest": RandomForestClassifier(
                labelCol="label",
                featuresCol="features",
                numTrees=100,
                maxDepth=5,
                seed=42,
            ),
        }

        metrics_rows = []
        prediction_frames = []
        for name, estimator in models.items():
            train_vec = assembler.transform(train_df)
            test_vec = assembler.transform(test_df)
            model = estimator.fit(train_vec)
            pred = model.transform(test_vec)

            metrics_rows.append(
                evaluate_predictions(pred, name, train_rows, test_rows)
            )

            prediction_frames.append(
                pred.select(
                    F.lit(name).alias("model_name"),
                    "run_id",
                    "run_attempt",
                    "event_time",
                    F.to_date("event_time").alias("run_date"),
                    "event",
                    "branch",
                    F.col("label").cast("int").alias("actual_failure"),
                    F.col("prediction").cast("int").alias("predicted_failure"),
                    F.round(
                        vector_to_array(F.col("probability")).getItem(1), 6
                    ).alias("failure_probability"),
                    F.lit("test").alias("split"),
                )
            )

        metrics_df = spark.createDataFrame(metrics_rows, schema=METRICS_SCHEMA).withColumn(
            "trained_at", F.current_timestamp()
        )
        write_gold(spark, metrics_df, "gold_ml_failure_metrics", "model_name")

        predictions_df = prediction_frames[0]
        for frame in prediction_frames[1:]:
            predictions_df = predictions_df.unionByName(frame)
        write_gold(
            spark,
            predictions_df,
            "gold_ml_failure_predictions",
            "model_name,run_id,run_attempt",
        )

        print("\n[INFO] Model comparison:")
        metrics_df.orderBy("model_name").show(truncate=False)

        best = metrics_df.orderBy(F.desc("auc")).first()
        if best is not None:
            print(
                f"[INFO] Best model by AUC: {best['model_name']} "
                f"(AUC={best['auc']:.4f}, target >= 0.70)"
            )

        dataset.unpersist()
        train_df.unpersist()
        test_df.unpersist()

    except Exception as exc:
        print(f"[ERROR] ml_failure job failed: {exc}")
        spark.stop()
        sys.exit(1)

    spark.stop()
    print("ML_FAILURE COMPLETED SUCCESSFULLY")
    sys.exit(0)


if __name__ == "__main__":
    main()
