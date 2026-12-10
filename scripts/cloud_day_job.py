"""Bounded distributed complete-day benchmark. Submit with --py-files ctr_code.zip.

The small manifest is read directly from a GCS URI using the Hadoop connector.
Output uses Spark's Hadoop filesystem support, including GCS on Dataproc.
"""
import argparse
import json
from datetime import datetime, timezone
import time

from pyspark.sql import SparkSession, functions as F

from ctr.common import NUMERIC, CATEGORICAL, read_spark_json
from ctr.spark_jobs import feature_counts

p = argparse.ArgumentParser()
p.add_argument("--manifest", required=True, help="GCS URI for the small source manifest")
p.add_argument("--output", required=True)
args = p.parse_args()
spark = (SparkSession.builder.appName("CTR-complete-day-benchmark")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "32").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
if spark.sparkContext.master.startswith("local"):
    raise ValueError("Cloud day benchmark requires a distributed Spark master")
started_utc = datetime.now(timezone.utc).isoformat()
started = time.perf_counter()
try:
    manifest = read_spark_json(spark, args.manifest)
    if len(manifest["days"]) != 1 or manifest["scope"] != "complete_source_days":
        raise ValueError("This benchmark accepts exactly one complete source day")
    day = manifest["days"][0]
    paths = [entry["local_path"] for entry in manifest["files"]]
    raw = spark.read.parquet(*paths).withColumn("day", F.to_date(F.lit(day)))
    cols = NUMERIC + CATEGORICAL
    aggregates = [F.count("*").alias("impressions"), F.sum("label").cast("long").alias("clicks"),
                  F.sum(F.when(F.col("label").isNull() | ~F.col("label").isin(0, 1), 1).otherwise(0)).alias("invalid_labels")]
    aggregates.extend(F.sum(F.col(c).isNull().cast("long")).alias(c + "__missing") for c in cols)
    aggregates.extend(F.approx_count_distinct(c, rsd=0.05).alias(c + "__approx_distinct") for c in CATEGORICAL)
    profile = raw.agg(*aggregates).first().asDict()
    if profile["impressions"] != manifest["rows"] or profile["invalid_labels"]:
        raise AssertionError("Source metadata row count or label validation failed")
    profile_elapsed = time.perf_counter() - started
    daily = raw.groupBy("day").agg(F.count("*").alias("impressions"), F.sum("label").cast("long").alias("clicks"))
    daily.write.mode("overwrite").parquet(args.output.rstrip("/") + "/daily")
    # Selected after development EDA: compact serving dimensions avoid unbounded Atlas state.
    serving_features = ["categorical_feature_6", "categorical_feature_9", "categorical_feature_13"]
    feature_counts(raw, serving_features).write.mode("overwrite").parquet(args.output.rstrip("/") + "/features")
    quantiles = raw.stat.approxQuantile(NUMERIC, [0.01, 0.5, 0.95, 0.99], 0.01)
    summary = {"scope": manifest["scope"], "source_revision": manifest["revision"], "day": day,
               "source_file_count": len(paths), "spark_input_file_count": len(raw.inputFiles()),
               "declared_compressed_input_bytes": manifest["compressed_input_bytes"],
               "profile": profile, "quantiles": dict(zip(NUMERIC, quantiles)),
               "quantile_rank_error": 0.01, "serving_features": serving_features,
               "master": spark.sparkContext.master, "application_id": spark.sparkContext.applicationId,
               "spark_version": spark.version, "started_utc": started_utc,
               "profile_elapsed_seconds": profile_elapsed, "elapsed_seconds": time.perf_counter() - started,
               "scale_out": True, "physical_input_bytes": "Extract Task Metrics/Input Metrics/Bytes Read from uncompressed Spark event log after job completion",
               "cost": "Pending cloud usage report; compute estimate is not a settled bill"}
    spark.createDataFrame([(json.dumps(summary, default=str),)], ["value"]).coalesce(1).write.mode("overwrite").text(args.output.rstrip("/") + "/summary")
    print("CTR_BENCHMARK_SUMMARY=" + json.dumps(summary, default=str), flush=True)
finally:
    spark.stop()
