from __future__ import annotations

import argparse
import os
import shutil
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

FRESHNESS_SLA_MS = 1000.0

def run_spark_report(input_path: str, output_dir: str, edge_metrics_csv: Optional[str] = None) -> None:
    spark = SparkSession.builder.appName("cs450-cloud-report").getOrCreate()
    os.makedirs(output_dir, exist_ok=True)

    records = _ensure_traffic_level(spark.read.json(input_path))
    with_gaps = _with_cross_batch_gaps(records)

    group_columns = ["mode", "traffic_level", "profile"]
    summary = (
        with_gaps.groupBy(*group_columns)
        .agg(
            F.count("*").alias("cloud_record_count"),
            F.countDistinct("batch_id").alias("batch_count"),
            F.avg("freshness_lag_ms").alias("avg_freshness_lag_ms"),
            F.expr("percentile_approx(freshness_lag_ms, 0.95)").alias("p95_freshness_lag_ms"),
            (F.sum("compressed_size_bytes") / F.count("*")).alias("bytes_per_event"),
            F.sum("cross_batch_sequence_gap").alias("sequence_gap_count"),
            F.avg(F.when(F.col("freshness_lag_ms") <= FRESHNESS_SLA_MS, 1.0).otherwise(0.0)).alias(
                "freshness_sla_met_rate"
            ),
        )
    )
    summary = summary.withColumn(
        "sequence_gap_rate",
        F.col("sequence_gap_count") / (F.col("cloud_record_count") + F.col("sequence_gap_count")),
    ).withColumn(
        "state_sync_quality_score",
        (F.col("freshness_sla_met_rate") + F.greatest(F.lit(0.0), F.lit(1.0) - F.col("sequence_gap_rate"))) / 2,
    )

    if edge_metrics_csv:
        edge = _ensure_traffic_level(spark.read.option("header", True).option("inferSchema", True).csv(edge_metrics_csv))
        publish = edge.groupBy(*group_columns).agg(
            F.avg(F.when(F.col("publish_status") == "success", 1.0).otherwise(0.0)).alias("publish_success_rate")
        )
        summary = summary.join(publish, group_columns, "left")

    summary = summary.orderBy(*group_columns)
    _write_single_csv(summary, os.path.join(output_dir, "cloud_comparison.csv"))
    spark.stop()

def _ensure_traffic_level(dataframe):
    if "traffic_level" in dataframe.columns:
        return dataframe
    return dataframe.withColumn("traffic_level", F.lit("custom"))

def _with_cross_batch_gaps(records):
    window = Window.partitionBy("run_id", "asset_id").orderBy("seq")
    previous_seq = F.lag("seq").over(window)
    return records.withColumn(
        "cross_batch_sequence_gap",
        F.when(previous_seq.isNull(), 0).otherwise(F.greatest(F.col("seq") - previous_seq - 1, F.lit(0))),
    )

def _write_single_csv(dataframe, path: str) -> None:
    temp_dir = path + ".tmp"
    if os.path.exists(temp_dir):
        shutil.rmtree(temp_dir)
    dataframe.coalesce(1).write.mode("overwrite").option("header", True).csv(temp_dir)
    part_file = next(name for name in os.listdir(temp_dir) if name.startswith("part-") and name.endswith(".csv"))
    os.replace(os.path.join(temp_dir, part_file), path)
    shutil.rmtree(temp_dir)

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="S3 URI or local path containing normalized JSONL records")
    parser.add_argument("--output-dir", default="results")
    parser.add_argument("--edge-metrics-csv")
    return parser.parse_args()

if __name__ == "__main__":
    args = parse_args()
    run_spark_report(args.input, args.output_dir, args.edge_metrics_csv)
