"""Ordered full-source file-stream replay with durable batch commits in GCS.

Each date is fully published before starting/restarting the SAME checkpointed
query. No next date is published until all available input is committed and
checked. This is historical replay, not a claim of live ad ingestion.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import time
from urllib.parse import urlparse

from google.cloud import storage
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from ctr.full_pipeline import FULL_FEATURES, compact_feature_counts
from ctr.spark_jobs import daily_counts

p = argparse.ArgumentParser()
p.add_argument("--bucket", required=True)
p.add_argument("--batch-prefix", default="full-v1")
p.add_argument("--output-prefix", default="replay-full-v1")
p.add_argument("--days", nargs="*")
args = p.parse_args()
client = storage.Client()
bucket = client.bucket(args.bucket)
contract = json.loads(bucket.blob(args.batch_prefix + "/contract.json").download_as_text())
identity = hashlib.sha256((contract["run_id"] + "ordered-file-replay-v1").encode()).hexdigest()[:20]
commits = [json.loads(b.download_as_text()) for b in client.list_blobs(args.bucket, prefix=args.batch_prefix + "/commits/") if b.name.endswith(".json")]
commits.sort(key=lambda c: c["day"])
if not commits:
    raise ValueError("No complete-day batch commits to replay")
days = [c["day"] for c in commits]
if args.days:
    days = sorted(args.days)
    if days != [c["day"] for c in commits][:len(days)]:
        raise ValueError("Bounded replay must be a chronological prefix of committed source dates")
out = args.output_prefix
root = f"gs://{args.bucket}/{out}"
identity_blob = bucket.blob(out + "/identity.json")
identity_record = {"run_id": identity, "batch_run_id": contract["run_id"], "features": FULL_FEATURES,
    "revision": contract["revision"], "ordering": "publish complete day, drain query, verify, then publish next day"}
if identity_blob.exists():
    if json.loads(identity_blob.download_as_text()) != identity_record:
        raise ValueError("Checkpoint contract differs")
else:
    if any(client.list_blobs(args.bucket, prefix=out + "/inbox/", max_results=1)):
        raise ValueError("Nonempty inbox without identity; choose a fresh output prefix")
    identity_blob.upload_from_string(json.dumps(identity_record), content_type="application/json", if_generation_match=0)

spark = (SparkSession.builder.appName("CTR-full-ordered-replay")
    .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "24").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
if spark.sparkContext.master.startswith("local"):
    raise ValueError("Full replay requires a distributed cluster")

def sink(microbatch, batch_id):
    marker = bucket.blob(f"{out}/batches/{batch_id:08d}.json")
    if marker.exists():
        old = json.loads(marker.download_as_text())
        if old["run_id"] != identity:
            raise ValueError("Microbatch identity mismatch")
        return
    started = time.perf_counter()
    microbatch.persist(StorageLevel.DISK_ONLY)
    try:
        daily = [r.asDict() for r in daily_counts(microbatch).collect()]
        features = [r.asDict() for r in compact_feature_counts(microbatch).collect()]
        record = {"run_id": identity, "batch_id": int(batch_id), "scope": "full_source_historical_replay",
            "daily": daily, "features": features, "impressions": sum(r["impressions"] for r in daily),
            "application_id": spark.sparkContext.applicationId,
            "committed_utc": datetime.now(timezone.utc).isoformat(), "elapsed_seconds": time.perf_counter() - started}
        marker.upload_from_string(json.dumps(record, default=str), content_type="application/json", if_generation_match=0)
        print("CTR_REPLAY_BATCH=" + json.dumps({k: record[k] for k in ("batch_id", "impressions", "elapsed_seconds")}), flush=True)
    finally:
        microbatch.unpersist()

try:
    for day in days:
        day_marker = bucket.blob(f"{out}/days/{day}.json")
        if day_marker.exists():
            print("CTR_REPLAY_DAY_ALREADY_VERIFIED=" + day, flush=True)
            continue
        expected = next(c for c in commits if c["day"] == day)
        manifest = json.loads(bucket.blob(f"source/manifests/manifest_{day}.json").download_as_text())
        if manifest["revision"] != contract["revision"]:
            raise ValueError("Source revision differs from checkpoint")
        def publish(entry):
            uri = urlparse(entry["local_path"])
            name = f"{out}/inbox/day={day}/" + uri.path.rsplit("/", 1)[-1]
            prior = bucket.get_blob(name)
            if prior:
                if prior.size != entry["size_bytes"] or (prior.metadata or {}).get("sha256") != entry["sha256"]:
                    raise ValueError("Published inbox object differs")
                return
            source = bucket.blob(uri.path.lstrip("/"))
            bucket.copy_blob(source, bucket, name, if_generation_match=0)
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(publish, manifest["files"]))
        schema = spark.read.parquet(manifest["files"][0]["local_path"]).schema
        stream = (spark.readStream.schema(schema).option("recursiveFileLookup", "true")
            .option("maxFilesPerTrigger", 10000).parquet(root + "/inbox")
            .withColumn("day", F.to_date(F.regexp_extract(F.input_file_name(), r"day=(\d{4}-\d{2}-\d{2})", 1)))
            .select("day", "label", *FULL_FEATURES))
        query = (stream.writeStream.option("checkpointLocation", root + "/checkpoint")
            .foreachBatch(sink).start())
        try:
            query.processAllAvailable()
            progress = query.lastProgress
        finally:
            query.stop()
        all_batches = [json.loads(b.download_as_text()) for b in client.list_blobs(args.bucket, prefix=out + "/batches/") if b.name.endswith(".json")]
        actual_daily = [r for b in all_batches for r in b["daily"] if str(r["day"]) == day]
        actual_features = {}
        for batch in all_batches:
            for row in batch["features"]:
                if str(row["day"]) == day:
                    k = (row["feature"], row["value_key"])
                    counts = actual_features.setdefault(k, [0, 0])
                    counts[0] += row["impressions"]
                    counts[1] += row["clicks"]
        expected_features = {(r["feature"], r["value_key"]): [r["impressions"], r["clicks"]] for r in expected["features"]}
        n = sum(r["impressions"] for r in actual_daily)
        clicks = sum(r["clicks"] for r in actual_daily)
        if (n, clicks) != (expected["profile"]["impressions"], expected["profile"]["clicks"]) or actual_features != expected_features:
            raise AssertionError("Full replay differs from full raw-source batch aggregates")
        result = {"run_id": identity, "day": day, "impressions": n, "clicks": clicks,
            "feature_keys_verified": len(expected_features), "passed": True, "progress": progress}
        day_marker.upload_from_string(json.dumps(result, default=str), content_type="application/json", if_generation_match=0)
        print("CTR_REPLAY_DAY_VERIFIED=" + day, flush=True)
    # Start the completed checkpoint once more, with no additional publications.
    before = sorted(b.name for b in client.list_blobs(args.bucket, prefix=out + "/batches/") if b.name.endswith(".json"))
    first_manifest = json.loads(bucket.blob(f"source/manifests/manifest_{days[0]}.json").download_as_text())
    schema = spark.read.parquet(first_manifest["files"][0]["local_path"]).schema
    restarted_stream = (spark.readStream.schema(schema).option("recursiveFileLookup", "true")
        .option("maxFilesPerTrigger", 10000).parquet(root + "/inbox")
        .withColumn("day", F.to_date(F.regexp_extract(F.input_file_name(), r"day=(\d{4}-\d{2}-\d{2})", 1)))
        .select("day", "label", *FULL_FEATURES))
    restarted = restarted_stream.writeStream.option("checkpointLocation", root + "/checkpoint").foreachBatch(sink).start()
    try:
        restarted.processAllAvailable()
        restart_progress = restarted.lastProgress
    finally:
        restarted.stop()
    after = sorted(b.name for b in client.list_blobs(args.bucket, prefix=out + "/batches/") if b.name.endswith(".json"))
    if before != after:
        raise AssertionError("Restart unexpectedly created additional committed batches")
    bucket.blob(out + "/restart_verification.json").upload_from_string(json.dumps({"passed": True,
        "run_id": identity, "committed_batches_before": len(before), "committed_batches_after": len(after),
        "verified_days": len(days), "progress": restart_progress,
        "check": "Actual query restart from completed checkpoint; no new input publication or batch commits"}, default=str), content_type="application/json")
    print("CTR_REPLAY_CHECKPOINT_RESTART_PASSED", flush=True)
finally:
    spark.stop()
