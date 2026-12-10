"""Official, revision-pinned file inventory and bounded development downloads."""
import argparse
from collections import Counter
from datetime import date
import hashlib
from pathlib import Path
import re
from urllib.parse import quote

import requests

from .common import REPO_ID, read_json, write_json

API = f"https://huggingface.co/api/datasets/{REPO_ID}"
DAY_PATTERN = re.compile(r"^data/day=(\d{4}-\d{2}-\d{2})/[^/]+\.parquet$")


def discover(output):
    session = requests.Session()
    response = session.get(API, timeout=90)
    response.raise_for_status()
    revision = response.json()["sha"]
    url = f"{API}/tree/{revision}?recursive=true&limit=1000"
    files = []
    while url:
        response = session.get(url, timeout=120)
        response.raise_for_status()
        for entry in response.json():
            match = DAY_PATTERN.match(entry.get("path", ""))
            if match and entry["type"] == "file":
                files.append({"path": entry["path"], "day": match[1], "size_bytes": entry["size"],
                              "git_oid": entry.get("oid"), "lfs_sha256": (entry.get("lfs") or {}).get("oid")})
        url = response.links.get("next", {}).get("url")
    files.sort(key=lambda f: (f["day"], f["path"]))
    days = sorted({f["day"] for f in files})
    if len(days) != 24 or (date.fromisoformat(days[-1]) - date.fromisoformat(days[0])).days != 23:
        raise ValueError(f"Expected 24 consecutive source-day directories, found {days}")
    counts = Counter(f["day"] for f in files)
    summary = {"repo_id": REPO_ID, "revision": revision, "day_count": len(days),
               "file_count": len(files), "compressed_source_bytes": sum(f["size_bytes"] for f in files),
               "days": [{"day": day, "file_count": counts[day],
                         "size_bytes": sum(f["size_bytes"] for f in files if f["day"] == day)} for day in days],
               "scope": "Metadata inventory only; not evidence that full data has been processed",
               "license": "CC-BY-NC-SA-4.0", "source": f"https://huggingface.co/datasets/{REPO_ID}"}
    write_json(output, {**summary, "files": files})
    write_json(Path(output).with_name("source_summary.json"), summary)
    print({k: summary[k] for k in ("revision", "day_count", "file_count", "compressed_source_bytes")})


def download(catalog_path, output, root, days, shards_per_day, max_bytes):
    import pyarrow.parquet as pq
    catalog = read_json(catalog_path)
    available = sorted({f["day"] for f in catalog["files"]})
    selected_days = days or available[:4]
    if len(set(selected_days)) != len(selected_days) or not set(selected_days) <= set(available):
        raise ValueError("Days must be distinct dates from the source catalog")
    selected = []
    for day in selected_days:
        candidates = [f for f in catalog["files"] if f["day"] == day]
        selected.extend(candidates if shards_per_day == 0 else candidates[:shards_per_day])
    total = sum(f["size_bytes"] for f in selected)
    if total > max_bytes:
        raise ValueError(f"Selection is {total:,} bytes; explicit download cap is {max_bytes:,}")
    result = []
    for entry in selected:
        destination = Path(root) / entry["path"]
        destination.parent.mkdir(parents=True, exist_ok=True)
        if not destination.exists() or destination.stat().st_size != entry["size_bytes"]:
            url = f"https://huggingface.co/datasets/{REPO_ID}/resolve/{catalog['revision']}/{quote(entry['path'], safe='/=')}"
            temp = destination.with_suffix(".partial")
            with requests.get(url, stream=True, timeout=(30, 180)) as response:
                response.raise_for_status()
                with temp.open("wb") as handle:
                    for chunk in response.iter_content(4 * 1024 * 1024):
                        handle.write(chunk)
            if temp.stat().st_size != entry["size_bytes"]:
                raise ValueError("Downloaded size differs from pinned catalog")
            temp.replace(destination)
        digest = hashlib.sha256()
        with destination.open("rb") as handle:
            for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                digest.update(chunk)
        if entry.get("lfs_sha256") and digest.hexdigest() != entry["lfs_sha256"]:
            raise ValueError("Downloaded SHA-256 differs from source metadata")
        metadata = pq.ParquetFile(destination).metadata
        result.append({**entry, "local_path": destination.as_posix(), "sha256": digest.hexdigest(),
                       "rows": metadata.num_rows, "row_groups": metadata.num_row_groups})
        print(f"Validated {entry['day']}: {destination.name}, {metadata.num_rows:,} rows", flush=True)
    all_selected = len(result) == len(catalog["files"])
    write_json(output, {"repo_id": REPO_ID, "revision": catalog["revision"], "scope": "full" if all_selected else "development_shards",
                        "selection": "First lexicographic shards per requested day; not a random sample",
                        "days": sorted(selected_days), "compressed_input_bytes": total,
                        "rows": sum(f["rows"] for f in result), "files": result})


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    discover_parser = commands.add_parser("discover")
    discover_parser.add_argument("--output", default="artifacts/source_catalog.json")
    download_parser = commands.add_parser("download")
    download_parser.add_argument("--catalog", default="artifacts/source_catalog.json")
    download_parser.add_argument("--output", default="artifacts/dev_manifest.json")
    download_parser.add_argument("--root", default="data/raw")
    download_parser.add_argument("--days", nargs="+")
    download_parser.add_argument("--shards-per-day", type=int, default=1, help="0 selects every shard of requested days")
    download_parser.add_argument("--max-bytes", type=int, default=350_000_000)
    args = parser.parse_args()
    if args.command == "discover":
        discover(args.output)
    else:
        if args.shards_per_day < 0:
            parser.error("shards-per-day must be nonnegative")
        download(args.catalog, args.output, args.root, args.days, args.shards_per_day, args.max_bytes)


if __name__ == "__main__":
    main()
