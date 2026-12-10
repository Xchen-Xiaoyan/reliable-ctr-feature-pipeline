"""Walk-forward CTR features from complete historical aggregates, never sampled labels."""
from pyspark.sql import functions as F, Window
from .full_pipeline import FULL_FEATURES


def add_full_history(raw, daily, features, alpha=50.0):
    previous_days = Window.orderBy("day").rowsBetween(Window.unboundedPreceding, -1)
    global_history = (daily.withColumn("prior_n", F.sum("impressions").over(previous_days))
        .withColumn("prior_c", F.sum("clicks").over(previous_days))
        .withColumn("prior_global", F.coalesce(F.col("prior_c") / F.col("prior_n"), F.lit(0.03))))
    # Fill date/key combinations before windowing, including keys absent on a date.
    keys = features.select("feature", "value_key").distinct()
    grid = daily.select("day").crossJoin(F.broadcast(keys))
    complete = grid.join(features, ["day", "feature", "value_key"], "left").fillna(0, ["impressions", "clicks"])
    previous_keys = Window.partitionBy("feature", "value_key").orderBy("day").rowsBetween(Window.unboundedPreceding, -1)
    history = (complete.withColumn("history_n", F.coalesce(F.sum("impressions").over(previous_keys), F.lit(0)))
        .withColumn("history_c", F.coalesce(F.sum("clicks").over(previous_keys), F.lit(0)))
        .join(F.broadcast(global_history.select("day", "prior_global")), "day")
        .withColumn("history_ctr", (F.col("history_c") + alpha * F.col("prior_global")) / (F.col("history_n") + alpha)))
    result = raw.join(F.broadcast(global_history.select("day", "prior_global")), "day")
    for index, feature in enumerate(FULL_FEATURES):
        key = F.regexp_replace(F.to_json(F.array(F.col(feature))), r"^\[|\]$", "")
        small = history.filter(F.col("feature") == feature).select("day", F.col("value_key").alias("join_value"),
            F.col("history_ctr").alias(f"history_ctr_{index}"))
        result = (result.withColumn("join_value", key).join(F.broadcast(small), ["day", "join_value"], "left")
            .drop("join_value").withColumn(f"history_ctr_{index}", F.coalesce(F.col(f"history_ctr_{index}"), F.col("prior_global"))))
    return result.drop("prior_global")
