"""Chronological LR baseline and prior-day CTR features, with explicit development scope."""
import argparse
from pathlib import Path
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import HashingTF, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F, Window

from .common import CATEGORICAL, FEATURES, NUMERIC, write_json
from .spark_jobs import feature_counts, daily_counts, read_inputs, spark_session


def prior_features(raw, alpha=50.0):
    """History for day d excludes all labels from d, including that row's label.

    Windows run over one aggregate row per observed date/value. Missing historical
    values fall back to the prior global rate, then an explicit cold-start prior.
    """
    day_window = Window.orderBy("day").rowsBetween(Window.unboundedPreceding, -1)
    global_daily = (daily_counts(raw)
                    .withColumn("prior_n", F.sum("impressions").over(day_window))
                    .withColumn("prior_c", F.sum("clicks").over(day_window))
                    .withColumn("prior_global", F.coalesce(F.col("prior_c") / F.col("prior_n"), F.lit(0.03))))
    history_window = Window.partitionBy("feature", "value_key").orderBy("day").rowsBetween(Window.unboundedPreceding, -1)
    history = (feature_counts(raw)
               .withColumn("history_n", F.coalesce(F.sum("impressions").over(history_window), F.lit(0)))
               .withColumn("history_c", F.coalesce(F.sum("clicks").over(history_window), F.lit(0)))
               .join(F.broadcast(global_daily.select("day", "prior_global")), "day")
               .withColumn("history_ctr", (F.col("history_c") + alpha * F.col("prior_global")) / (F.col("history_n") + alpha)))
    history = history.cache()
    result = raw
    for i, feature in enumerate(FEATURES):
        value = F.regexp_replace(F.to_json(F.array(F.col(feature))), r"^\[|\]$", "")
        selected = history.filter(F.col("feature") == feature).select("day", F.col("value_key").alias("join_value"),
                                                                      F.col("history_ctr").alias(f"history_ctr_{i}"))
        result = (result.withColumn("join_value", value).join(selected, ["day", "join_value"], "left").drop("join_value"))
    return result


def prepare(frame):
    expressions = [F.col("day"), F.col("label").cast("double")]
    for i, c in enumerate(NUMERIC):
        v = F.coalesce(F.col(c).cast("double"), F.lit(0.0))
        expressions.append((F.signum(v) * F.log1p(F.abs(v))).alias(f"num_{i}"))
        expressions.append(F.col(c).isNull().cast("double").alias(f"missing_{i}"))
    expressions.append(F.array(*[F.concat(F.lit(c + "="), F.coalesce(F.col(c), F.lit("<MISSING>"))) for c in CATEGORICAL]).alias("tokens"))
    for i in range(len(FEATURES)):
        expressions.append(F.col(f"history_ctr_{i}").cast("double"))
    return frame.select(*expressions)


def evaluate(predictions, p_column="p"):
    p = F.greatest(F.lit(1e-12), F.least(F.lit(1 - 1e-12), F.col(p_column)))
    rows = predictions.agg(F.count("*").alias("rows"), F.sum("label").alias("clicks"),
        F.avg(-(F.col("label") * F.log(p) + (1 - F.col("label")) * F.log(1 - p))).alias("log_loss")).first().asDict()
    if rows["clicks"] in (0, rows["rows"]):
        rows["auc"] = None
    else:
        rows["auc"] = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol=p_column,
                        metricName="areaUnderROC", numBins=1000).evaluate(predictions)
    return rows


def train(spark, manifest, output, max_rows_per_day):
    started = time.perf_counter()
    out = Path(output)
    out.mkdir(parents=True, exist_ok=True)
    raw, coverage = read_inputs(spark, manifest)
    days = coverage["days"]
    if len(days) < 4:
        raise ValueError("Need at least 4 dates for development train/validation/test split")
    # Full 24-day mode: 18/3/3. Development mode: first n-2 / penultimate / last.
    train_days, valid_days, test_days = (days[:18], days[18:21], days[21:]) if len(days) == 24 else (days[:-2], days[-2:-1], days[-1:])
    enriched = prior_features(raw)
    if max_rows_per_day:
        # Deliberately bounded development prefix, NOT a representative evaluation.
        limited = None
        for day in days:
            part = enriched.filter(F.col("day") == day).limit(max_rows_per_day)
            limited = part if limited is None else limited.unionByName(part)
        enriched = limited
    data = prepare(enriched).cache()
    training = data.filter(F.col("day").isin(train_days)).cache()
    train_info = training.agg(F.count("*").alias("n"), F.avg("label").alias("rate")).first()
    if train_info["n"] == 0 or train_info["rate"] in (0, 1):
        raise ValueError("Training data requires both classes")
    metrics = []
    for split, dates in (("validation", valid_days), ("test", test_days)):
        baseline = data.filter(F.col("day").isin(dates)).withColumn("p", F.lit(train_info["rate"]))
        metrics.append({"model": "constant_train_rate", "split": split, **evaluate(baseline)})
    numeric_cols = [x for i in range(len(NUMERIC)) for x in (f"num_{i}", f"missing_{i}")]
    for name, extra in (("logistic_regression", []), ("logistic_regression_prior_ctr", [f"history_ctr_{i}" for i in range(len(FEATURES))])):
        pipeline = Pipeline(stages=[HashingTF(inputCol="tokens", outputCol="hashed", numFeatures=2**15),
                            VectorAssembler(inputCols=["hashed", *numeric_cols, *extra], outputCol="features"),
                            LogisticRegression(featuresCol="features", labelCol="label", maxIter=15, regParam=0.01)])
        fit_start = time.perf_counter()
        model = pipeline.fit(training)
        fit_seconds = time.perf_counter() - fit_start
        model.write().overwrite().save(str(out / name))
        for split, dates in (("validation", valid_days), ("test", test_days)):
            scored = model.transform(data.filter(F.col("day").isin(dates))).withColumn("p", vector_to_array("probability")[1]).cache()
            metrics.append({"model": name, "split": split, "fit_seconds": fit_seconds, **evaluate(scored)})
            (scored.withColumn("bucket", F.least(F.floor(F.col("p") * 10), F.lit(9)))
             .groupBy("bucket").agg(F.count("*").alias("n"), F.avg("p").alias("mean_prediction"), F.avg("label").alias("observed_sample_ctr"))
             .write.mode("overwrite").parquet(str(out / f"calibration_{name}_{split}")))
            scored.unpersist()
    write_json(out / "metrics.json", {"scope": coverage["scope"], "max_rows_per_day": max_rows_per_day,
        "training_rows": train_info["n"], "train_rate": train_info["rate"], "train_days": train_days,
        "validation_days": valid_days, "test_days": test_days, "metrics": metrics,
        "historical_features": "Prior dates only; predict day, reveal labels after day, update for next day (walk-forward)",
        "cold_start_prior": 0.03, "alpha": 50, "elapsed_seconds": time.perf_counter() - started,
        "warning": "Nonrandom development shards and optional prefix limits; results are not full-dataset performance."})
    data.unpersist()
    training.unpersist()
    print("Chronological model comparison complete", flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--manifest", default="artifacts/dev_manifest.json")
    p.add_argument("--output", default="artifacts/model")
    p.add_argument("--master")
    p.add_argument("--max-rows-per-day", type=int, default=10000, help="0 uses every row; default is development-only")
    args = p.parse_args()
    if args.max_rows_per_day < 0:
        p.error("max-rows-per-day must be nonnegative")
    spark = spark_session(args.master)
    try:
        train(spark, args.manifest, args.output, args.max_rows_per_day)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
