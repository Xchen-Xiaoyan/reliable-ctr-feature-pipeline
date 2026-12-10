"""Run recorded MQL examples and compare their results with DuckDB SQL."""
from datetime import datetime, timezone
from pathlib import Path
import time

import duckdb

from .common import mongo_database, read_json, write_json
from .serving import committed_ids, daily_pipeline, feature_pipeline


def main():
    root = Path("artifacts/full_cloud")
    if not (root / "atlas_verification.json").exists() or not (root / "analytics/daily.parquet").exists():
        root = Path("artifacts/final_evidence")
    proof = read_json(root / "atlas_verification.json")
    db = mongo_database()
    try:
        if db.name != "ctr_final_full":
            raise ValueError("Select ctr_final_full for full-source MQL examples")
        batches = committed_ids(db, proof["run_id"])
        examples = {
            "atlas_daily_totals": daily_pipeline(proof["run_id"], batches),
            "atlas_historical_lookup": feature_pipeline(
                proof["run_id"], batches, "categorical_feature_9", "2015-03-07"
            ),
        }
        folder = root / "queries"
        folder.mkdir(exist_ok=True)
        checks = []
        with duckdb.connect() as con:
            daily_path = str(root / "analytics/daily.parquet")
            features_path = str(root / "analytics/feature_daily.parquet")
            expected_daily = con.execute(
                "SELECT day::VARCHAR, impressions, clicks FROM read_parquet(?) ORDER BY day", [daily_path]
            ).fetchall()
            expected_features = con.execute("""
                SELECT value_key, sum(impressions)::BIGINT AS impressions, sum(clicks)::BIGINT AS clicks
                FROM read_parquet(?) WHERE feature = ? AND day <= CAST(? AS DATE)
                GROUP BY value_key HAVING sum(impressions) >= 100
                ORDER BY impressions DESC LIMIT 100
            """, [features_path, "categorical_feature_9", "2015-03-07"]).fetchall()
            for name, pipeline in examples.items():
                collection = db.daily_batches if name == "atlas_daily_totals" else db.feature_batches
                started = time.perf_counter()
                result = list(collection.aggregate(pipeline))
                seconds = time.perf_counter() - started
                actual = [(row["_id"], row["impressions"], row["clicks"]) for row in result]
                expected = expected_daily if name == "atlas_daily_totals" else expected_features
                if actual != expected:
                    raise AssertionError(name + " differs from DuckDB")
                # Pipeline files contain aggregate run IDs, without private endpoint information.
                write_json(Path("queries") / (name + ".mql.json"), pipeline)
                write_json(folder / (name + ".json"), {
                    "pipeline": pipeline, "results": result, "elapsed_seconds": seconds,
                    "matches_duckdb": True, "checked_utc": datetime.now(timezone.utc).isoformat(),
                })
                checks.append({"query": name, "rows": len(result), "matches_duckdb": True,
                               "elapsed_seconds": seconds})
        write_json(folder / "verification.json", {"passed": True, "queries": checks})
        print(checks)
    finally:
        db.client.close()


if __name__ == "__main__":
    main()
