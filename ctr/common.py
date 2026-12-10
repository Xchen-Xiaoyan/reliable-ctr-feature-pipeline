import json
import os
from pathlib import Path

NUMERIC = [f"integer_feature_{i}" for i in range(1, 14)]
CATEGORICAL = [f"categorical_feature_{i}" for i in range(1, 27)]
FEATURES = ["categorical_feature_5", "categorical_feature_6", "categorical_feature_13"]
REPO_ID = "criteo/CriteoClickLogs"


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    temp.replace(path)


def read_spark_json(spark, path):
    """Read a small manifest via the cluster Hadoop filesystem, not --files paths."""
    rows = spark.read.text(path, wholetext=True).collect()
    if len(rows) != 1:
        raise ValueError("Manifest URI must resolve to exactly one JSON file")
    return json.loads(rows[0].value)


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def sample_view(con, manifest):
    """Only fixed manifest files are included; do not glob stale downloaded shards."""
    entries = read_json(manifest)["files"]
    if not entries:
        raise ValueError("Empty input manifest")
    queries = []
    for entry in entries:
        local = Path(entry["local_path"]).resolve()
        if not local.is_file():
            raise FileNotFoundError(local)
        queries.append(
            f"SELECT * EXCLUDE(day), CAST({sql_string(entry['day'])} AS DATE) AS day "
            f"FROM read_parquet({sql_string(local.as_posix())}, hive_partitioning=true)"
        )
    con.execute("CREATE OR REPLACE VIEW impressions AS " + " UNION ALL ".join(queries))
    return entries


def mongo_database():
    from pymongo import MongoClient
    uri = os.environ.get("CTR_MONGODB_URI")
    if not uri:
        raise RuntimeError("Set CTR_MONGODB_URI privately; never put credentials in arguments or files in the repo")
    name = os.environ.get("CTR_MONGODB_DATABASE", "ctr_final_dev")
    if not name.startswith("ctr_final_"):
        raise ValueError("Use a dedicated ctr_final_* database, not an earlier assignment database")
    client = MongoClient(uri, serverSelectionTimeoutMS=15000)
    return client[name]
