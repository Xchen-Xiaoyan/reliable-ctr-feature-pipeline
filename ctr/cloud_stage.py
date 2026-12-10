"""Revision-pinned bounded source staging to a private GCS prefix, using ADC.

Each worker downloads one shard into a temporary file, verifies it, uploads it,
then releases that file. A full source day never needs to fit on Cloud Shell disk.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
from pathlib import Path
import tempfile
import time
from urllib.parse import quote, urlparse

from google.cloud import storage
from google.api_core.exceptions import GoogleAPICallError
import pyarrow.parquet as pq
import requests

from .common import REPO_ID, read_json, write_json


def stage(catalog_path, destination, days, max_bytes, workers, output):
    catalog = catalog_path if isinstance(catalog_path, dict) else read_json(catalog_path)
    available = {f["day"] for f in catalog["files"]}
    if not set(days) <= available or len(days) != len(set(days)):
        raise ValueError("Choose distinct days from the pinned catalog")
    selected = [f for f in catalog["files"] if f["day"] in days]
    size = sum(f["size_bytes"] for f in selected)
    if size > max_bytes:
        raise ValueError(f"Selection {size:,} bytes exceeds explicit cap {max_bytes:,}")
    parsed = urlparse(destination)
    if parsed.scheme != "gs" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError("Destination must name a private bucket and nonempty project-owned prefix")
    started = time.perf_counter()
    prefix = parsed.path.strip("/")

    def transfer_once(entry):
        client = storage.Client()
        bucket = client.bucket(parsed.netloc)
        blob = bucket.blob(f"{prefix}/{catalog['revision']}/{entry['path']}", chunk_size=8 * 1024 * 1024)
        existing = bucket.get_blob(blob.name)
        if existing:
            meta = existing.metadata or {}
            if (existing.size == entry["size_bytes"] and meta.get("source_revision") == catalog["revision"]
                    and meta.get("verified") == "true" and meta.get("source_path") == entry["path"]):
                return {**entry, "local_path": f"gs://{bucket.name}/{blob.name}", "rows": int(meta["rows"]),
                        "sha256": meta["sha256"], "reused": True}
            raise ValueError("Existing object is not verified for this pinned source; choose a fresh prefix")
        with tempfile.TemporaryDirectory(prefix="ctr-shard-") as temp_dir:
            shard = Path(temp_dir) / "source.parquet"
            digest = hashlib.sha256()
            url = f"https://huggingface.co/datasets/{REPO_ID}/resolve/{catalog['revision']}/{quote(entry['path'], safe='/=')}"
            with requests.get(url, stream=True, timeout=(30, 180)) as response:
                response.raise_for_status()
                with shard.open("wb") as handle:
                    for chunk in response.iter_content(4 * 1024 * 1024):
                        handle.write(chunk)
                        digest.update(chunk)
            sha = digest.hexdigest()
            if shard.stat().st_size != entry["size_bytes"]:
                raise ValueError("Source size differs from pinned metadata")
            if entry.get("lfs_sha256") and sha != entry["lfs_sha256"]:
                raise ValueError("Source SHA-256 mismatch")
            rows = pq.ParquetFile(shard).metadata.num_rows
            blob.metadata = {"source_revision": catalog["revision"], "source_path": entry["path"],
                             "sha256": sha, "rows": str(rows), "verified": "true"}
            # Explicit MD5 is supported by the image's older SDK as well as SDK 3.x.
            # Source authenticity/integrity was independently checked with SHA-256 above.
            blob.upload_from_filename(str(shard), if_generation_match=0, checksum="md5", timeout=300)
        return {**entry, "local_path": f"gs://{bucket.name}/{blob.name}", "rows": rows, "sha256": sha, "reused": False}

    def transfer(entry):
        for attempt in range(4):
            try:
                result = transfer_once(entry)
                result["transfer_attempts"] = attempt + 1
                return result
            except (requests.exceptions.RequestException, GoogleAPICallError, ConnectionError, TimeoutError) as exc:
                status = getattr(exc, "code", None)
                status = status() if callable(status) else status
                response = getattr(exc, "response", None)
                status = getattr(response, "status_code", status)
                # Permission, missing-source and other permanent 4xx failures
                # are not hidden behind an extended retry loop.
                if attempt == 3 or (isinstance(status, int) and 400 <= status < 500 and status not in (408, 429)):
                    raise
                print(f"Retrying source transfer {entry['path']} after {type(exc).__name__}; attempt {attempt + 2}/4", flush=True)
                time.sleep(2 ** (attempt + 1))

    completed = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(transfer, entry) for entry in selected]
        try:
            for future in as_completed(futures):
                completed.append(future.result())
                if len(completed) % 25 == 0 or len(completed) == len(selected):
                    print(f"Staged {len(completed)}/{len(selected)} files", flush=True)
        except BaseException:
            for pending in futures:
                pending.cancel()
            raise
    completed.sort(key=lambda f: (f["day"], f["path"]))
    manifest = {"repo_id": REPO_ID, "revision": catalog["revision"], "scope": "full" if len(completed) == len(catalog["files"]) else "complete_source_days",
                "days": sorted(days), "rows": sum(f["rows"] for f in completed), "compressed_input_bytes": size,
                "file_count": len(completed), "elapsed_staging_seconds": time.perf_counter() - started, "files": completed}
    write_json(output, manifest)
    storage.Client().bucket(parsed.netloc).blob(f"{prefix}/manifests/{Path(output).name}").upload_from_string(
        __import__('json').dumps(manifest, indent=2), content_type="application/json")
    print({k: v for k, v in manifest.items() if k != "files"}, flush=True)
    return manifest


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default="artifacts/source_catalog.json")
    p.add_argument("--destination", required=True, help="gs://private-bucket/project-owned-prefix")
    p.add_argument("--days", nargs="+", required=True)
    p.add_argument("--max-bytes", type=int, default=13_000_000_000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--output", default="artifacts/cloud_day_manifest.json")
    args = p.parse_args()
    if not 1 <= args.workers <= 8:
        p.error("workers must be 1..8")
    stage(args.catalog, args.destination, args.days, args.max_bytes, args.workers, args.output)


if __name__ == "__main__":
    main()
