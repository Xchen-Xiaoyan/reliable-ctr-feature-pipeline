"""Fetch completed cloud results and independently verify the whole source day locally."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, local_storage_client, run_gcloud
from ctr.common import write_json
from ctr.cloud_verify import verify

p = argparse.ArgumentParser()
p.add_argument("--skip-verify", action="store_true")
args = p.parse_args()
client = local_storage_client()
bucket = client.bucket(BUCKET)
out = Path("artifacts/cloud")
out.mkdir(parents=True, exist_ok=True)
summary_parts = [b for b in client.list_blobs(BUCKET, prefix="benchmarks/day-2015-02-15/summary/") if b.name.endswith(".txt")]
if len(summary_parts) != 1:
    raise ValueError("No unique successful analytical summary found")
summary = json.loads(summary_parts[0].download_as_text())
write_json(out / "day_summary.json", summary)
bucket.blob("source/manifests/cloud_day_manifest.json").download_to_filename("artifacts/cloud_day_manifest.json")
application = summary["application_id"]
events = [b for b in client.list_blobs(BUCKET, prefix="events/") if application in b.name and not b.name.endswith(".inprogress")]
if not events:
    raise ValueError("Completed event log not found")
event_folder = out / "events"
event_folder.mkdir(exist_ok=True)
event_paths = []
for event in events:
    path = event_folder / Path(event.name).name
    event.download_to_filename(path)
    event_paths.append(str(path))
import subprocess
subprocess.run([sys.executable, "scripts/summarize_spark_events.py", *event_paths, "--output", "artifacts/cloud_day_io.json"], check=True)
clusters = run_gcloud(["dataproc", "clusters", "list", "--region=us-central1", "--format=json"], json_result=True)
instances = run_gcloud(["compute", "instances", "list", "--filter=name~ctr-day-bench-1104", "--format=json"], json_result=True)
write_json(out / "clusters_after.json", clusters)
write_json(out / "instances_after.json", instances)
print({"rows": summary["profile"]["impressions"], "clicks": summary["profile"]["clicks"],
       "seconds": summary["elapsed_seconds"], "application": application,
       "remaining_benchmark_clusters": len([c for c in clusters if c.get("clusterName") == "ctr-day-bench-1104"]),
       "remaining_benchmark_instances": len(instances)}, flush=True)
if not args.skip_verify:
    verify("artifacts/cloud_day_manifest.json", "artifacts/cloud_day_independent.json", client=client)
