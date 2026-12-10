"""Idempotent aggregate serving; public benchmark aggregates only, dedicated database."""
import argparse
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import time

import duckdb
from pymongo import ReplaceOne

from .common import mongo_database, read_json, sql_string, write_json


def document(row, run_id, batch_id, scope):
    row = dict(row)
    row["day"] = str(row["day"])[:10]
    identity = [run_id, int(batch_id), row["day"], row.get("feature"), row.get("value_key")]
    row.update(_id=hashlib.sha256(json.dumps(identity).encode()).hexdigest(),
               run_id=run_id, batch_id=int(batch_id), scope=scope)
    for key in ("impressions", "clicks"):
        row[key] = int(row[key])
    return row


def replace_rows(collection, rows, run_id, batch_id, scope):
    operations = []
    total = 0
    for row in rows:
        doc = document(row, run_id, batch_id, scope)
        operations.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(operations) == 500:
            collection.bulk_write(operations, ordered=False)
            total += len(operations)
            operations = []
    if operations:
        collection.bulk_write(operations, ordered=False)
        total += len(operations)
    return total


def indexes(db):
    db.daily_batches.create_index([("run_id", 1), ("day", 1)])
    db.feature_batches.create_index([("run_id", 1), ("feature", 1), ("day", 1), ("value_key", 1)])


def publish_frames(daily, features, run_id, batch_id, scope):
    db = mongo_database()
    try:
        indexes(db)
        replace_rows(db.daily_batches, (r.asDict() for r in daily.toLocalIterator()), run_id, batch_id, scope)
        replace_rows(db.feature_batches, (r.asDict() for r in features.toLocalIterator()), run_id, batch_id, scope)
        # Consumers must filter to committed batches to avoid observing a partial multi-collection write.
        db.committed_batches.replace_one({"_id": f"{run_id}:{batch_id}"},
            {"_id": f"{run_id}:{batch_id}", "run_id": run_id, "batch_id": batch_id, "scope": scope}, upsert=True)
    finally:
        db.client.close()


def committed_ids(db, run_id):
    return [r["batch_id"] for r in db.committed_batches.find({"run_id": run_id}, {"batch_id": 1})]


def daily_pipeline(run_id, batches):
    return [{"$match": {"run_id": run_id, "batch_id": {"$in": batches}}},
            {"$group": {"_id": "$day", "impressions": {"$sum": "$impressions"}, "clicks": {"$sum": "$clicks"}}},
            {"$sort": {"_id": 1}}]


def feature_pipeline(run_id, batches, feature, through_day):
    return [{"$match": {"run_id": run_id, "batch_id": {"$in": batches}, "feature": feature, "day": {"$lte": through_day}}},
            {"$group": {"_id": "$value_key", "impressions": {"$sum": "$impressions"}, "clicks": {"$sum": "$clicks"}}},
            {"$match": {"impressions": {"$gte": 100}}},
            {"$set": {"sample_ctr": {"$divide": ["$clicks", "$impressions"]}}},
            {"$sort": {"impressions": -1}}, {"$limit": 100}]


def verify_replay(replay_dir, duckdb_dir, output, publish=False, verify_atlas=False):
    replay_dir = Path(replay_dir)
    summary = read_json(replay_dir / "summary.json")
    con = duckdb.connect()
    # Only read committed local batches.
    batches = sorted(replay_dir.glob("batch_*/committed.json"))
    if not batches:
        raise ValueError("No committed replay batches")
    daily_paths = [str(p) for b in batches for p in (b.parent / "daily").glob("*.parquet")]
    feature_paths = [str(p) for b in batches for p in (b.parent / "features").glob("*.parquet")]
    con.read_parquet(daily_paths).create_view("stream_daily")
    con.read_parquet(feature_paths).create_view("stream_features")
    actual = con.execute("SELECT day::VARCHAR, sum(impressions)::BIGINT, sum(clicks)::BIGINT FROM stream_daily GROUP BY day ORDER BY day").fetchall()
    expected = con.execute(f"SELECT day::VARCHAR, impressions::BIGINT, clicks::BIGINT FROM read_csv_auto({sql_string(str(Path(duckdb_dir) / 'daily_metrics.csv'))}) ORDER BY day").fetchall()
    if actual != expected:
        raise AssertionError("Streaming daily counts differ from independent raw-source DuckDB")
    feature_diff = con.execute(f"""WITH s AS (SELECT day, feature, value_key, sum(impressions)::BIGINT AS impressions,
        sum(clicks)::BIGINT AS clicks FROM stream_features GROUP BY ALL)
        SELECT count(*) FROM s FULL OUTER JOIN read_parquet({sql_string(str(Path(duckdb_dir) / 'feature_daily.parquet'))}) b
        USING(day, feature, value_key) WHERE s.impressions IS DISTINCT FROM b.impressions OR s.clicks IS DISTINCT FROM b.clicks""").fetchone()[0]
    if feature_diff:
        raise AssertionError("Streaming feature counts differ from independent raw source")
    evidence = {"passed": True, "daily_match": True, "feature_mismatches": feature_diff,
                "impressions": sum(r[1] for r in actual), "committed_batches": len(batches),
                "scope": summary["scope"], "atlas_verified": False}
    if publish or verify_atlas:
        db = mongo_database()
        try:
            indexes(db)
            for committed in (batches if publish else []):
                batch_id = read_json(committed)["batch_id"]
                for table, folder in (("daily_batches", "daily"), ("feature_batches", "features")):
                    data = con.sql(f"SELECT * FROM read_parquet({sql_string(str(committed.parent / folder / '*.parquet'))})").to_arrow_table()
                    replace_rows(db[table], data.to_pylist(), summary["run_id"], batch_id, summary["scope"])
                db.committed_batches.replace_one({"_id": f"{summary['run_id']}:{batch_id}"},
                    {"_id": f"{summary['run_id']}:{batch_id}", "run_id": summary["run_id"], "batch_id": batch_id, "scope": summary["scope"]}, upsert=True)
            started = time.perf_counter()
            mongo_rows = list(db.daily_batches.aggregate(daily_pipeline(summary["run_id"], committed_ids(db, summary["run_id"]))))
            evidence["atlas_query_seconds"] = time.perf_counter() - started
            mongo_counts = [(r["_id"], r["impressions"], r["clicks"]) for r in mongo_rows]
            if mongo_counts != expected:
                raise AssertionError("Atlas daily counts differ")
            # Exact per-key/day comparison; not only a global total.
            queried = list(db.feature_batches.aggregate([
                {"$match": {"run_id": summary["run_id"], "batch_id": {"$in": committed_ids(db, summary["run_id"])}}},
                {"$group": {"_id": {"day": "$day", "feature": "$feature", "value_key": "$value_key"},
                             "impressions": {"$sum": "$impressions"}, "clicks": {"$sum": "$clicks"}}}]))
            remote = {(r["_id"]["day"], r["_id"]["feature"], r["_id"]["value_key"]): (r["impressions"], r["clicks"]) for r in queried}
            local = {(str(d), f, v): (n, c) for d, f, v, n, c in con.execute(
                "SELECT day, feature, value_key, sum(impressions)::BIGINT, sum(clicks)::BIGINT FROM stream_features GROUP BY ALL").fetchall()}
            if remote != local:
                raise AssertionError("Atlas feature counts differ")
            evidence.update(atlas_verified=True, atlas_feature_keys_verified=len(remote), database=db.name,
                            run_id=summary["run_id"], daily_documents=db.daily_batches.count_documents({"run_id": summary["run_id"]}),
                            feature_documents=db.feature_batches.count_documents({"run_id": summary["run_id"]}))
        finally:
            db.client.close()
    write_json(output, evidence)
    print(evidence)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--replay-dir", default="artifacts/replay")
    p.add_argument("--duckdb-dir", default="artifacts/duckdb")
    p.add_argument("--output", default="artifacts/replay_verification.json")
    p.add_argument("--publish", action="store_true", help="Write public aggregates to the dedicated Atlas database")
    p.add_argument("--verify-atlas", action="store_true", help="Read-only Atlas verification of already published batches")
    args = p.parse_args()
    verify_replay(args.replay_dir, args.duckdb_dir, args.output, args.publish, args.verify_atlas)


if __name__ == "__main__":
    main()
