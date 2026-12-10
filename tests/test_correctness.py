from datetime import date
import os

import pytest

from ctr.serving import document
from ctr.common import write_json


def test_large_download_is_rejected_before_network(tmp_path, monkeypatch):
    from ctr.source import download
    import requests
    def forbidden(*args, **kwargs):
        raise AssertionError("Network must not be used when the selection exceeds its cap")
    monkeypatch.setattr(requests, "get", forbidden)
    catalog = tmp_path / "catalog.json"
    write_json(catalog, {"revision": "test", "files": [
        {"path": "data/day=2015-02-15/part.parquet", "day": "2015-02-15", "size_bytes": 10_000}]})
    with pytest.raises(ValueError, match="explicit download cap"):
        download(catalog, tmp_path / "manifest.json", tmp_path / "data", None, 1, 100)


def test_sink_identity_is_stable_and_preserves_missing_keys():
    base = {"day": date(2015, 2, 15), "feature": "C5", "value_key": "null", "impressions": 5, "clicks": 2}
    a = document(base, "run", 1, "development_shards")
    assert a == document(base, "run", 1, "development_shards")
    assert a["_id"] != document({**base, "value_key": '"null"'}, "run", 1, "development_shards")["_id"]
    assert a["_id"] != document(base, "run", 2, "development_shards")["_id"]


@pytest.mark.skipif(os.environ.get("CTR_TEST_SPARK") != "1", reason="Set CTR_TEST_SPARK=1 under Linux with Java")
def test_history_excludes_same_day_and_future_labels(tmp_path):
    from pyspark.sql import functions as F
    from ctr.model import prior_features
    from ctr.spark_jobs import spark_session
    spark = spark_session("local[2]")
    try:
        from ctr.common import read_spark_json
        from ctr.spark_jobs import feature_counts
        manifest_path = tmp_path / "multiline_manifest.json"
        write_json(manifest_path, {"days": ["2015-02-15"], "scope": "完整日"})
        assert read_spark_json(spark, str(manifest_path))["scope"] == "完整日"
        schema = "day string, label int, categorical_feature_5 string, categorical_feature_6 string, categorical_feature_13 string"
        rows = [("2015-02-15", 0, "a", "x", "z"), ("2015-02-15", 1, "a", "x", "z"),
                ("2015-02-16", 0, "a", "x", "z"), ("2015-02-16", 1, "a", "x", "z"),
                ("2015-02-17", 1, "a", "x", "z")]
        raw = spark.createDataFrame(rows, schema).withColumn("day", F.to_date("day"))
        selected = feature_counts(raw, ["categorical_feature_6"]).collect()
        assert sum(r.impressions for r in selected) == 5
        assert {r.feature for r in selected} == {"categorical_feature_6"}
        enriched = prior_features(raw, alpha=50)
        values = enriched.select("day", "history_ctr_0").collect()
        assert all(r.history_ctr_0 == pytest.approx(0.03) for r in values if str(r.day) == "2015-02-15")
        assert all(r.history_ctr_0 == pytest.approx(0.5) for r in values if str(r.day) == "2015-02-16")
        # Change every day-16 label: its own day-16 features must remain identical.
        altered = raw.withColumn("label", F.when(F.col("day") == "2015-02-16", 1).otherwise(F.col("label")))
        altered_values = prior_features(altered, alpha=50).filter(F.col("day") == "2015-02-16").select("history_ctr_0").collect()
        assert all(r.history_ctr_0 == pytest.approx(0.5) for r in altered_values)
    finally:
        spark.stop()
