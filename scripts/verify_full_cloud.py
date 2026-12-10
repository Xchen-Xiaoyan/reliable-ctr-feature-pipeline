"""Independent raw-label SQL verification for every completed full source date."""
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, local_storage_client
from ctr.common import read_json, write_json
from ctr.cloud_verify import verify

client = local_storage_client()
bucket = client.bucket(BUCKET)
root = Path("artifacts/full_cloud/independent")
root.mkdir(parents=True, exist_ok=True)
catalog = read_json("artifacts/source_summary.json")
commits = sorted([json.loads(b.download_as_text()) for b in client.list_blobs(BUCKET, prefix="full-v1/commits/") if b.name.endswith(".json")], key=lambda c: c["day"])
results = []
for commit in commits:
    day = commit["day"]
    output = root / (day + ".json")
    if not output.exists():
        manifest = root / (day + "_manifest.json")
        bucket.blob(f"source/manifests/manifest_{day}.json").download_to_filename(manifest)
        verify(manifest, output, client=client)
    result = read_json(output)
    expected = commit["profile"]
    if (result["impressions"], result["clicks"], result["file_count"], result["revision"], result["days"]) != (
        expected["impressions"], expected["clicks"], commit["source_file_count"], commit["source_revision"], [day]):
        raise AssertionError("Raw independent result differs from distributed batch: " + day)
    results.append(result)
all_dates = [d["day"] for d in catalog["days"]]
complete = [r["days"][0] for r in results] == all_dates
summary = {"complete_24_days": complete, "verified_days": len(results), "all_available_counts_match": True,
    "source_revision": catalog["revision"], "file_count": sum(r["file_count"] for r in results),
    "impressions": sum(r["impressions"] for r in results), "clicks": sum(r["clicks"] for r in results),
    "days": results, "engines": ["Distributed Spark", "Independent raw-label PyArrow + DuckDB SQL"]}
if complete and summary["file_count"] != catalog["file_count"]:
    raise AssertionError("Full coverage does not match pinned catalog")
write_json("artifacts/full_cloud/independent_summary.json", summary)
print({k: v for k, v in summary.items() if k != "days"}, flush=True)
