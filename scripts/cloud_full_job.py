"""Resumable day-at-a-time full-source batch processing on a bounded cluster."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import time
from urllib.parse import urlparse

from google.cloud import storage
from pyspark.sql import SparkSession, functions as F
from ctr.cloud_stage import stage
from ctr.full_pipeline import (FULL_FEATURES, TRANSFORM_VERSION, SAMPLE_FRACTION,
                               SAMPLE_SEED, profile_and_sample, compact_feature_counts)

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
p.add_argument("--bucket", required=True)
p.add_argument("--prefix", default="full-v1")
p.add_argument("--days", nargs="*")
args = p.parse_args()
client = storage.Client()
bucket = client.bucket(args.bucket)
uri = urlparse(args.catalog)
catalog = json.loads(client.bucket(uri.netloc).blob(uri.path.lstrip("/")).download_as_text())
days = sorted({f["day"] for f in catalog["files"]})
if args.days:
    if not set(args.days) <= set(days):
        raise ValueError("Date outside pinned source catalog")
    days = sorted(args.days)
contract = {"revision": catalog["revision"], "features": FULL_FEATURES,
    "transform_version": TRANSFORM_VERSION, "sample_fraction": SAMPLE_FRACTION, "sample_seed": SAMPLE_SEED}
identity = hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).hexdigest()[:20]
contract["run_id"] = identity
contract_blob = bucket.blob(args.prefix + "/contract.json")
if contract_blob.exists():
    if json.loads(contract_blob.download_as_text()) != contract:
        raise ValueError("Existing output belongs to a different processing contract")
else:
    contract_blob.upload_from_string(json.dumps(contract), content_type="application/json", if_generation_match=0)

spark = (SparkSession.builder.appName("CTR-full-24-day-batch")
    .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "24")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
if spark.sparkContext.master.startswith("local"):
    raise ValueError("Full processing requires distributed Spark")
try:
    for day in days:
        key = f"{args.prefix}/commits/{day}.json"
        if bucket.blob(key).exists():
            prior = json.loads(bucket.blob(key).download_as_text())
            if prior["run_id"] != identity:
                raise ValueError("Day commit contract differs")
            print("CTR_DAY_ALREADY_COMMITTED=" + day, flush=True)
            continue
        started = time.perf_counter()
        started_utc = datetime.now(timezone.utc).isoformat()
        manifest = stage(catalog, f"gs://{args.bucket}/source", [day], 15_000_000_000, 8, f"manifest_{day}.json")
        root = f"gs://{args.bucket}/{args.prefix}"
        raw = spark.read.parquet(*[f["local_path"] for f in manifest["files"]]).withColumn("day", F.to_date(F.lit(day)))
        scan_start = time.perf_counter()
        profile = profile_and_sample(raw, root + "/samples/day=" + day)
        if profile["impressions"] != manifest["rows"] or profile["invalid_labels"]:
            raise AssertionError("Full scan row count or labels differ from source")
        profile_seconds = time.perf_counter() - scan_start
        features = compact_feature_counts(raw).collect()
        for feature in FULL_FEATURES:
            selected = [r for r in features if r.feature == feature]
            if (sum(r.impressions for r in selected), sum(r.clicks for r in selected)) != (profile["impressions"], profile["clicks"]):
                raise AssertionError("Feature aggregates do not cover the complete date")
        sample_rows = spark.read.parquet(root + "/samples/day=" + day).count()
        summary = {"run_id": identity, "scope": "complete_source_days", "day": day,
            "source_revision": catalog["revision"], "source_file_count": len(manifest["files"]),
            "declared_compressed_input_bytes": manifest["compressed_input_bytes"], "profile": profile,
            "features": [r.asDict() for r in features], "serving_features": FULL_FEATURES,
            "sample_rows": sample_rows, "sample_fraction": SAMPLE_FRACTION,
            "sample_seed": SAMPLE_SEED, "sample_scope": "Bernoulli model/EDA sample; counts and missingness use full input",
            "application_id": spark.sparkContext.applicationId, "master": spark.sparkContext.master,
            "spark_version": spark.version, "started_utc": started_utc,
            "ingress_seconds": manifest["elapsed_staging_seconds"], "profile_seconds": profile_seconds,
            "elapsed_seconds": time.perf_counter() - started}
        bucket.blob(key).upload_from_string(json.dumps(summary, default=str), content_type="application/json", if_generation_match=0)
        print("CTR_DAY_COMMITTED=" + json.dumps({k: summary[k] for k in ("day", "source_file_count", "sample_rows", "elapsed_seconds")}), flush=True)
finally:
    spark.stop()
