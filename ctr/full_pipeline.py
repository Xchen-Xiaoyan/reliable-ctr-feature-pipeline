"""Shared full-source feature contract and bounded distributed transformations."""
from functools import reduce

from pyspark.sql import Observation, functions as F
from .common import NUMERIC, CATEGORICAL

FULL_FEATURES = ["categorical_feature_6", "categorical_feature_9", "categorical_feature_13"]
TRANSFORM_VERSION = "full-v1"
SAMPLE_FRACTION = 0.001
SAMPLE_SEED = 32030


def compact_feature_counts(frame, columns=FULL_FEATURES):
    """Aggregate raw keys first; serialize only the small resulting key space."""
    parts = []
    for column in columns:
        part = (frame.groupBy("day", column)
                .agg(F.count("*").alias("impressions"), F.sum("label").cast("long").alias("clicks")))
        parts.append(part.select("day", F.lit(column).alias("feature"),
            F.regexp_replace(F.to_json(F.array(F.col(column))), r"^\[|\]$", "").alias("value_key"),
            "impressions", "clicks"))
    return reduce(lambda left, right: left.unionByName(right), parts)


def profile_and_sample(raw, output, fraction=SAMPLE_FRACTION):
    """Full-data metrics precede Bernoulli sampling in the logical plan.

    Observation performs these aggregations during the same full source scan
    that writes a small model/EDA sample. The sample is never the count oracle.
    """
    observation = Observation("full_source_profile")
    metrics = [F.count("*").alias("impressions"), F.sum("label").cast("long").alias("clicks"),
        F.sum(F.when(F.col("label").isNull() | ~F.col("label").isin(0, 1), 1).otherwise(0)).alias("invalid_labels")]
    metrics += [F.sum(F.col(c).isNull().cast("long")).alias(c + "__missing") for c in NUMERIC + CATEGORICAL]
    metrics += [expr for c in NUMERIC for expr in (F.min(c).alias(c + "__min"), F.max(c).alias(c + "__max"))]
    observed = raw.observe(observation, *metrics)
    observed.sample(False, fraction, SAMPLE_SEED).coalesce(12).write.mode("overwrite").parquet(output)
    return observation.get
