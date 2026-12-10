"""Publish committed GCS stream aggregates with privately configured Atlas access."""
import json
import os
from pathlib import Path
import time

from .common import mongo_database, write_json
from .gcp import BUCKET, local_storage_client
from .serving import indexes, replace_rows, committed_ids, daily_pipeline


def publish():
    if os.environ.get("CTR_MONGODB_DATABASE") != "ctr_final_full":
        raise ValueError("Full-source serving requires the dedicated ctr_final_full database")
    client = local_storage_client()
    identity = json.loads(client.bucket(BUCKET).blob("replay-full-v1/identity.json").download_as_text())
    run_id = identity["run_id"]
    batches = [json.loads(b.download_as_text()) for b in client.list_blobs(BUCKET, prefix="replay-full-v1/batches/") if b.name.endswith(".json")]
    if not batches:
        raise ValueError("No committed distributed replay batches")
    if any(b["run_id"] != run_id for b in batches):
        raise ValueError("Stream batch identity differs")
    db = mongo_database()
    try:
        indexes(db)
        for batch in sorted(batches, key=lambda b: b["batch_id"]):
            batch_id = batch["batch_id"]
            replace_rows(db.daily_batches, batch["daily"], run_id, batch_id, batch["scope"])
            replace_rows(db.feature_batches, batch["features"], run_id, batch_id, batch["scope"])
            marker = {"_id": f"{run_id}:{batch_id}", "run_id": run_id, "batch_id": batch_id, "scope": batch["scope"]}
            db.committed_batches.replace_one({"_id": marker["_id"]}, marker, upsert=True)
        ids = committed_ids(db, run_id)
        started = time.perf_counter()
        actual = list(db.daily_batches.aggregate(daily_pipeline(run_id, ids)))
        elapsed = time.perf_counter() - started
        expected = {}
        expected_features = {}
        for batch in batches:
            for r in batch["daily"]:
                counts = expected.setdefault(str(r["day"]), [0, 0])
                counts[0] += r["impressions"]
                counts[1] += r["clicks"]
            for r in batch["features"]:
                counts = expected_features.setdefault((str(r["day"]), r["feature"], r["value_key"]), [0, 0])
                counts[0] += r["impressions"]
                counts[1] += r["clicks"]
        if {r["_id"]: [r["impressions"], r["clicks"]] for r in actual} != expected:
            raise AssertionError("Atlas daily query differs from committed distributed stream")
        remote = list(db.feature_batches.aggregate([
            {"$match": {"run_id": run_id, "batch_id": {"$in": ids}}},
            {"$group": {"_id": {"day": "$day", "feature": "$feature", "value_key": "$value_key"},
                "impressions": {"$sum": "$impressions"}, "clicks": {"$sum": "$clicks"}}}]))
        remote_features = {(r["_id"]["day"], r["_id"]["feature"], r["_id"]["value_key"]): [r["impressions"], r["clicks"]] for r in remote}
        if remote_features != expected_features:
            raise AssertionError("Atlas feature query differs from distributed stream")
        evidence = {"passed": True, "run_id": run_id, "database": db.name,
            "verified_days": len(expected), "committed_batches": len(batches),
            "impressions": sum(n for n, c in expected.values()), "clicks": sum(c for n, c in expected.values()),
            "feature_keys_verified": len(expected_features), "daily_query_seconds": elapsed,
            "scope": "Committed distributed historical stream",
            "execution": "Cloud Run" if os.environ.get("CLOUD_RUN_JOB") else "Local publisher",
            "credentials_source": "Private process environment"}
        write_json("artifacts/full_cloud/atlas_verification.json", evidence)
        write_json("artifacts/full_cloud/replay_batches.json", batches)
        write_json("artifacts/full_cloud/replay_identity.json", identity)
        print(evidence, flush=True)
    finally:
        db.client.close()


if __name__ == "__main__":
    from pymongo.errors import PyMongoError
    try:
        publish()
    except PyMongoError as exc:
        raise SystemExit("Atlas publish failed: " + type(exc).__name__) from None
