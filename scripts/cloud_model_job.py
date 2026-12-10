"""Chronological model study on Bernoulli samples spanning all 24 source days.

Full-input aggregates supply history; fitted/evaluated row counts are explicitly
sampled and reported. This script does not claim 4B-row model training.
"""
import argparse
import json
import time
import sys

from google.cloud import storage
from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import HashingTF, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from ctr.full_history import add_full_history
from ctr.full_pipeline import FULL_FEATURES, SAMPLE_FRACTION
from ctr.common import NUMERIC, CATEGORICAL
from ctr.model import prepare, evaluate

p = argparse.ArgumentParser()
p.add_argument("--bucket", required=True)
p.add_argument("--batch-prefix", default="full-v1")
p.add_argument("--output-prefix", default="models-full-v1")
args = p.parse_args()
client = storage.Client()
bucket = client.bucket(args.bucket)
commits = sorted([json.loads(b.download_as_text()) for b in client.list_blobs(args.bucket, prefix=args.batch_prefix + "/commits/") if b.name.endswith(".json")], key=lambda c: c["day"])
if len(commits) != 24 or len({c["source_revision"] for c in commits}) != 1:
    raise ValueError("Require exactly 24 complete dates from one revision")
days = [c["day"] for c in commits]
prior_blob = bucket.get_blob(args.output_prefix + "/metrics.json")
if prior_blob:
    prior = json.loads(prior_blob.download_as_text())
    if (prior["source_revision"] != commits[0]["source_revision"] or prior["features"] != FULL_FEATURES
            or prior["train_days"] + prior["validation_days"] + prior["test_days"] != days
            or prior["sample_fraction"] != SAMPLE_FRACTION):
        raise ValueError("Existing model study belongs to a different source/feature contract")
    print("CTR_MODEL_STUDY_ALREADY_COMMITTED", flush=True)
    sys.exit(0)
train_days, valid_days, test_days = days[:18], days[18:21], days[21:]
spark = (SparkSession.builder.appName("CTR-full-coverage-temporal-model-study")
    .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "24").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
started = time.perf_counter()
output = f"gs://{args.bucket}/{args.output_prefix}"
try:
    daily = spark.createDataFrame([(c["day"], int(c["profile"]["impressions"]), int(c["profile"]["clicks"])) for c in commits], "day string, impressions long, clicks long").withColumn("day", F.to_date("day"))
    feature_rows = [r for c in commits for r in c["features"]]
    features = spark.createDataFrame(feature_rows).withColumn("day", F.to_date("day"))
    raw = spark.read.parquet(f"gs://{args.bucket}/{args.batch_prefix}/samples").withColumn("day", F.to_date("day"))
    data = prepare(add_full_history(raw, daily, features))
    hashed = HashingTF(inputCol="tokens", outputCol="hashed", numFeatures=2**15).transform(data).drop("tokens").persist(StorageLevel.MEMORY_AND_DISK)
    actual_days = sorted(str(r.day) for r in hashed.select("day").distinct().collect())
    if actual_days != days:
        raise AssertionError("Model sample is missing dates")
    training = hashed.filter(F.col("day").isin(train_days))
    train_rows = training.count()
    total_train_n = sum(c["profile"]["impressions"] for c in commits[:18])
    train_rate = sum(c["profile"]["clicks"] for c in commits[:18]) / total_train_n
    metrics = []
    for split, dates in (("validation", valid_days), ("test", test_days)):
        scored = hashed.filter(F.col("day").isin(dates)).withColumn("p", F.lit(train_rate))
        metrics.append({"model": "constant_full_training_rate", "split": split, **evaluate(scored)})
    numeric = [x for i in range(len(NUMERIC)) for x in (f"num_{i}", f"missing_{i}")]
    for name, extra in (("logistic_regression", []), ("logistic_regression_prior_ctr", [f"history_ctr_{i}" for i in range(len(FULL_FEATURES))])):
        model = Pipeline(stages=[VectorAssembler(inputCols=["hashed", *numeric, *extra], outputCol="features"),
            LogisticRegression(maxIter=20, regParam=0.01, labelCol="label", featuresCol="features")])
        fit_start = time.perf_counter()
        fitted = model.fit(training)
        fit_seconds = time.perf_counter() - fit_start
        fitted.write().overwrite().save(output + "/" + name)
        for split, dates in (("validation", valid_days), ("test", test_days)):
            scored = (fitted.transform(hashed.filter(F.col("day").isin(dates)))
                .withColumn("p", vector_to_array("probability")[1]).persist(StorageLevel.MEMORY_AND_DISK))
            metrics.append({"model": name, "split": split, "fit_seconds": fit_seconds, **evaluate(scored)})
            calibration = (scored.withColumn("bucket", F.least(F.floor(F.col("p") * 20), F.lit(19)))
                .groupBy("bucket").agg(F.count("*").alias("n"), F.avg("p").alias("mean_prediction"), F.avg("label").alias("observed_sample_ctr")))
            calibration.coalesce(1).write.mode("overwrite").parquet(output + f"/calibration/{name}/{split}")
            scored.unpersist()
    # These EDA statistics describe the Bernoulli sample, with the scope explicit.
    raw_sample_rows = raw.count()
    quantiles = dict(zip(NUMERIC, raw.stat.approxQuantile(NUMERIC, [0.01, 0.5, 0.95, 0.99], 0.01)))
    cardinality = raw.agg(*[F.approx_count_distinct(c).alias(c) for c in CATEGORICAL]).first().asDict()
    summary = {"scope": "Bernoulli model/EDA sample spanning all 24 full source days", "sample_fraction": SAMPLE_FRACTION,
        "source_revision": commits[0]["source_revision"], "training_rows": train_rows, "total_sample_rows": raw_sample_rows,
        "full_source_impressions": sum(c["profile"]["impressions"] for c in commits), "full_training_rate": train_rate,
        "train_days": train_days, "validation_days": valid_days, "test_days": test_days, "metrics": metrics,
        "history_source": "Complete raw-input day/value aggregates, strictly prior dates; walk-forward reveal after each day",
        "features": FULL_FEATURES, "cold_start_prior": 0.03, "alpha": 50,
        "auc_method": "Spark BinaryClassificationEvaluator, numBins=1000 (approximate)",
        "tuning": "Fixed regParam=0.01, maxIter=20; no test-based selection",
        "quantiles_sample_only": quantiles, "approx_distinct_sample_only": cardinality,
        "application_id": spark.sparkContext.applicationId, "elapsed_seconds": time.perf_counter() - started,
        "warning": "Model evaluation uses a 0.1% Bernoulli sample. Labels reflect publisher class-dependent sampling; probabilities are not calibrated production CTR."}
    bucket.blob(args.output_prefix + "/metrics.json").upload_from_string(json.dumps(summary, default=str), content_type="application/json", if_generation_match=0)
    print("CTR_MODEL_SUMMARY=" + json.dumps(summary), flush=True)
finally:
    spark.stop()
