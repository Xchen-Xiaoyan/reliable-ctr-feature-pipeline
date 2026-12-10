"""Verify that optimization preserves full-input metrics and encoded keys."""
import os
import pytest


@pytest.mark.skipif(os.environ.get("CTR_TEST_SPARK") != "1", reason="Linux Spark integration")
def test_full_observation_precedes_sample_and_compact_keys_match(tmp_path):
    from pyspark.sql import functions as F
    from ctr.common import NUMERIC, CATEGORICAL
    from ctr.full_pipeline import profile_and_sample, compact_feature_counts, FULL_FEATURES
    from ctr.spark_jobs import spark_session, feature_counts
    spark = spark_session("local[2]")
    try:
        raw = spark.range(1000).withColumn("label", (F.col("id") % 3 == 0).cast("int"))
        raw = raw.withColumn("day", F.to_date(F.lit("2015-02-15")))
        for c in NUMERIC:
            raw = raw.withColumn(c, F.when(F.col("id") % 5 != 0, F.col("id")))
        for c in CATEGORICAL:
            raw = raw.withColumn(c, F.when(F.col("id") % 4 == 0, F.lit(None))
                .when(F.col("id") % 4 == 1, F.lit("null"))
                .when(F.col("id") % 4 == 2, F.lit('quoted"value')).otherwise(F.lit("a\\b")))
        dest = str(tmp_path / "sample")
        result = profile_and_sample(raw, dest, fraction=0.01)
        assert result["impressions"] == 1000
        assert result["clicks"] == 334
        assert result["integer_feature_1__missing"] == 200
        assert result["categorical_feature_6__missing"] == 250
        assert 0 < spark.read.parquet(dest).count() < 1000
        keys = lambda df: sorted(tuple(r) for r in df.orderBy("day", "feature", "value_key").collect())
        assert keys(compact_feature_counts(raw)) == keys(feature_counts(raw, FULL_FEATURES))
        from ctr.full_history import add_full_history
        from ctr.spark_jobs import daily_counts
        tiny = spark.createDataFrame([
            ("2015-02-15", 0, "a", "x", "z"), ("2015-02-15", 1, "a", "x", "z"),
            ("2015-02-16", 1, "b", "x", "z"), ("2015-02-17", 0, "a", "x", "z")],
            "day string, label int, categorical_feature_6 string, categorical_feature_9 string, categorical_feature_13 string").withColumn("day", F.to_date("day"))
        # A reappearing key must retain its history across a date with no occurrence.
        enriched = add_full_history(tiny, daily_counts(tiny), compact_feature_counts(tiny))
        rows = {str(r.day): r.history_ctr_0 for r in enriched.select("day", "history_ctr_0").collect()}
        assert rows["2015-02-15"] == pytest.approx(0.03)
        assert rows["2015-02-16"] == pytest.approx(0.5)
        assert rows["2015-02-17"] == pytest.approx((1 + 50 * 2 / 3) / 52)
        changed = tiny.withColumn("label", F.when(F.col("day") == "2015-02-16", 0).otherwise(F.col("label")))
        changed_history = add_full_history(tiny, daily_counts(changed), compact_feature_counts(changed))
        same_day = changed_history.filter(F.col("day") == "2015-02-16").first()
        assert same_day.history_ctr_0 == pytest.approx(rows["2015-02-16"])
    finally:
        spark.stop()
