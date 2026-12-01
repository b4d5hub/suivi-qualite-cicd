"""Shared helpers for the Gold Hudi jobs."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gold_config import gold_path, silver_path
from silver_common import build_hudi_options


def load_silver(spark: SparkSession, table: str) -> DataFrame:
    """Read a Silver Hudi table and drop Hudi metadata columns."""
    raw = spark.read.format("hudi").load(silver_path(table))
    data_cols = [c for c in raw.columns if not c.startswith("_hoodie_")]
    return raw.select(*data_cols)


def write_gold(
    spark: SparkSession,
    df: DataFrame,
    table: str,
    recordkey_field: str,
) -> int:
    """Upsert a Gold DataFrame into s3a://cicd-lakehouse/gold/<table> as Hudi COW.

    Every Gold table gets a `refreshed_at` column that is used as the Hudi
    precombine field, so re-running the pipeline updates rows in place instead
    of appending duplicates.
    """
    enriched = df.withColumn("refreshed_at", F.current_timestamp())
    options = build_hudi_options(
        table_name=table,
        recordkey_field=recordkey_field,
        precombine_field="refreshed_at",
    )
    path = gold_path(table)
    (
        enriched.write.format("hudi")
        .options(**options)
        .mode("append")
        .save(path)
    )
    total = spark.read.format("hudi").load(path).count()
    print(f"[OK] Gold Hudi table '{table}' written at {path} (total rows={total})")
    return total


def read_gold(spark: SparkSession, table: str) -> DataFrame:
    """Read a Gold Hudi table and drop Hudi metadata columns."""
    raw = spark.read.format("hudi").load(gold_path(table))
    data_cols = [c for c in raw.columns if not c.startswith("_hoodie_")]
    return raw.select(*data_cols)
