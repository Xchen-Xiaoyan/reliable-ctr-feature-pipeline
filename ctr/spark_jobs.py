"""Spark raw-source aggregation and ordered historical Structured Streaming replay.

Use Linux/WSL locally. In cluster mode leave --master unset so spark-submit controls it.
"""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import shutil
import time

from pyspark.sql import SparkSession, functions as F

from .common import FEATURES, read_json, write_json


def spark_session(master=None):
    builder = (SparkSession.builder.appName("CriteoCTR")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.session.timeZone", "UTC"))
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_inputs(spark, manifest_path):
    manifest = read_json(manifest_path)
    grouped = defaultdict(list)
    for entry in manifest["files"]:
        raw_path = entry["local_path"]
        grouped[entry["day"]].append(raw_path if "://" in raw_path else str(Path(raw_path).resolve()))
    frame = None
    for day, paths in sorted(grouped.items()):
        part = spark.read.parquet(*paths).withColumn("day", F.to_date(F.lit(day)))
        frame = part if frame is None else frame.unionByName(part)
    if frame is None:
        raise ValueError("Empty input manifest")
    return frame, manifest


def daily_counts(frame):
    return frame.groupBy("day").agg(F.count("*").alias("impressions"), F.sum("label").cast("long").alias("clicks"))


def feature_counts(frame, feature_columns=FEATURES):
    structs = [F.struct(F.lit(c).alias("feature"),
               F.regexp_replace(F.to_json(F.array(F.col(c))), r"^\[|\]$", "").alias("value_key")) for c in feature_columns]
    return (frame.select("day", "label", F.explode(F.array(*structs)).alias("f"))
            .select("day", "label", "f.*").groupBy("day", "feature", "value_key")
            .agg(F.count("*").alias("impressions"), F.sum("label").cast("long").alias("clicks")))


def batch(spark, manifest_path, output):
    start = time.perf_counter()
    frame, manifest = read_inputs(spark, manifest_path)
    if frame.filter(F.col("label").isNull() | ~F.col("label").isin(0, 1)).limit(1).count():
        raise ValueError("Invalid label")
    daily = daily_counts(frame).cache()
    rows = sorted([r.asDict() for r in daily.collect()], key=lambda r: r["day"])
    daily.write.mode("overwrite").parquet(str(Path(output) / "daily"))
    feature_counts(frame).write.mode("overwrite").parquet(str(Path(output) / "features"))
    write_json(Path(output) / "summary.json", {"engine": "Spark", "version": spark.version,
               "master": spark.sparkContext.master, "scope": manifest["scope"], "source_revision": manifest["revision"],
               "impressions": sum(r["impressions"] for r in rows), "clicks": sum(r["clicks"] for r in rows),
               "days": rows, "declared_compressed_input_bytes": manifest["compressed_input_bytes"],
               "physical_bytes_scanned": None, "elapsed_seconds": time.perf_counter() - start,
               "scale_out_verified": not spark.sparkContext.master.startswith("local")})
    daily.unpersist()
    print("Spark batch aggregation complete", flush=True)


def replay(spark, manifest_path, output, max_files, use_mongo):
    start = time.perf_counter()
    frame, manifest = read_inputs(spark, manifest_path)
    out = Path(output).resolve()
    inbox = out / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    identity = hashlib.sha256(json.dumps({"revision": manifest["revision"],
                              "files": [(f["path"], f.get("sha256")) for f in manifest["files"]]}, sort_keys=True).encode()).hexdigest()[:20]
    identity_file = out / "identity.json"
    if identity_file.exists() and read_json(identity_file)["run_id"] != identity:
        raise ValueError("Checkpoint belongs to a different input manifest; choose a fresh output directory")
    write_json(identity_file, {"run_id": identity, "scope": manifest["scope"], "revision": manifest["revision"]})

    def sink(microbatch, batch_id):
        microbatch.persist()
        target = out / f"batch_{batch_id:08d}"
        daily = daily_counts(microbatch).cache()
        features = feature_counts(microbatch).cache()
        daily.write.mode("overwrite").parquet(str(target / "daily"))
        features.write.mode("overwrite").parquet(str(target / "features"))
        if use_mongo:
            from .serving import publish_frames
            publish_frames(daily, features, identity, batch_id, manifest["scope"])
        counts = [r.asDict() for r in daily.collect()]
        write_json(target / "committed.json", {"run_id": identity, "batch_id": batch_id, "daily": counts,
                   "impressions": sum(r["impressions"] for r in counts), "mongo_written": use_mongo})
        daily.unpersist()
        features.unpersist()
        microbatch.unpersist()

    query = (spark.readStream.schema(frame.schema).option("maxFilesPerTrigger", max_files)
             .option("basePath", str(inbox)).parquet(str(inbox)).writeStream
             .option("checkpointLocation", str(out / "checkpoint")).foreachBatch(sink).start())
    grouped = defaultdict(list)
    for entry in manifest["files"]:
        grouped[entry["day"]].append(entry)
    try:
        for day, files in sorted(grouped.items()):
            day_dir = inbox / f"day={day}"
            day_dir.mkdir(exist_ok=True)
            for entry in files:
                source = Path(entry["local_path"])
                destination = day_dir / source.name
                if destination.exists():
                    if destination.stat().st_size != source.stat().st_size:
                        raise ValueError("Published file differs from manifest input")
                    continue
                temp = day_dir / ("." + source.name + ".partial")
                shutil.copyfile(source, temp)
                temp.replace(destination)
            # A day is fully drained before any file from the next day is published.
            query.processAllAvailable()
            write_json(out / "published_through.json", {"day": day, "run_id": identity})
            print(f"Replay drained day {day}", flush=True)
        progress = query.recentProgress
    finally:
        query.stop()
    committed = [read_json(p) for p in sorted(out.glob("batch_*/committed.json"))]
    actual_rows = sum(b["impressions"] for b in committed)
    if actual_rows != manifest["rows"]:
        raise AssertionError(f"Stream rows {actual_rows} differ from source rows {manifest['rows']}")
    write_json(out / "summary.json", {"run_id": identity, "scope": manifest["scope"], "source_revision": manifest["revision"],
               "days": sorted(grouped), "impressions": actual_rows, "committed_batches": len(committed),
               "master": spark.sparkContext.master, "elapsed_seconds_this_invocation": time.perf_counter() - start,
               "recent_progress": progress, "mode": "Historical day-ordered replay, not a live ad feed",
               "sink": "MongoDB and Parquet" if use_mongo else "Parquet only; Atlas not yet verified"})


def main():
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["batch", "replay"])
    p.add_argument("--manifest", default="artifacts/dev_manifest.json")
    p.add_argument("--output")
    p.add_argument("--master", help="Use local[2] for development; omit under cluster spark-submit")
    p.add_argument("--max-files", type=int, default=8)
    p.add_argument("--mongo", action="store_true")
    args = p.parse_args()
    spark = spark_session(args.master)
    try:
        if args.command == "batch":
            batch(spark, args.manifest, args.output or "artifacts/spark")
        else:
            replay(spark, args.manifest, args.output or "artifacts/replay", args.max_files, args.mongo)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
