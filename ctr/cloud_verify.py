"""Independent whole-day label-column verification via PyArrow and DuckDB.

Reads released labels from every staged file. It does not import Spark output.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from urllib.parse import urlparse

import duckdb
from google.cloud import storage
import pyarrow.parquet as pq

from .common import read_json, write_json


def verify(manifest_path, output, client=None):
    manifest = read_json(manifest_path)
    started = time.perf_counter()
    client = client or storage.Client()

    def count(entry):
        uri = urlparse(entry["local_path"])
        blob = client.bucket(uri.netloc).blob(uri.path.lstrip("/"))
        # Small range-read buffers prevent a one-column check from downloading whole shards.
        with blob.open("rb", chunk_size=256 * 1024) as handle:
            table = pq.ParquetFile(handle).read(columns=["label"])
        with duckdb.connect() as con:
            con.execute("SET threads=1")
            con.register("released_labels", table)
            n, clicks, invalid = con.execute("""SELECT count(*), sum(label)::BIGINT,
                count(*) FILTER (WHERE label IS NULL OR label NOT IN (0, 1)) FROM released_labels""").fetchone()
        if n != entry["rows"] or invalid:
            raise AssertionError("Independent label count or validation differs from source metadata")
        return {"day": entry["day"], "path": entry["path"], "impressions": n, "clicks": clicks}

    results = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for future in as_completed([pool.submit(count, f) for f in manifest["files"]]):
            results.append(future.result())
            if len(results) % 25 == 0 or len(results) == len(manifest["files"]):
                print(f"Independently checked {len(results)}/{len(manifest['files'])} files", flush=True)
    summary = {"engine": "DuckDB over PyArrow-decoded source label columns", "scope": manifest["scope"],
               "revision": manifest["revision"], "days": manifest["days"], "file_count": len(results),
               "impressions": sum(r["impressions"] for r in results), "clicks": sum(r["clicks"] for r in results),
               "elapsed_seconds": time.perf_counter() - started, "checks": "Every staged file, not a sample; no Spark-derived inputs"}
    if summary["impressions"] != manifest["rows"]:
        raise AssertionError("Day totals differ from source metadata")
    write_json(output, summary)
    write_json(str(output).replace(".json", "_files.json"), sorted(results, key=lambda r: r["path"]))
    print(summary, flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--manifest", default="artifacts/cloud_day_manifest.json")
    p.add_argument("--output", default="artifacts/cloud_day_independent.json")
    args = p.parse_args()
    verify(args.manifest, args.output)
