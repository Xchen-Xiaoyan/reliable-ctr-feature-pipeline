"""Fetch small, non-secret progress records and a bounded driver-log tail."""
import argparse
import json
from pathlib import Path
import sys
from urllib.parse import urlparse
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, local_storage_client, run_gcloud
from ctr.common import write_json

p = argparse.ArgumentParser()
p.add_argument("--job")
p.add_argument("--log", action="store_true")
args = p.parse_args()
client = local_storage_client()
workflow_blob = client.bucket(BUCKET).blob("full-v1/controller-evidence/workflow_status.json")
if workflow_blob.exists():
    workflow = json.loads(workflow_blob.download_as_text())
    write_json("artifacts/full_cloud/workflow_status.json", workflow)
    print({"controller_execution": workflow.get("controller_execution"),
           "active_step": workflow.get("active_step"), "active_job": workflow.get("active_job"),
           "completed": workflow.get("completed"), "error": workflow.get("error")}, flush=True)
commits = [json.loads(b.download_as_text()) for b in client.list_blobs(BUCKET, prefix="full-v1/commits/") if b.name.endswith(".json")]
commits.sort(key=lambda c: c["day"])
write_json("artifacts/full_cloud/commits.json", commits)
print({"completed_dates": len(commits), "rows": sum(c["profile"]["impressions"] for c in commits),
       "source_bytes": sum(c["declared_compressed_input_bytes"] for c in commits),
       "days": [{"day": c["day"], "seconds": c["elapsed_seconds"], "sample_rows": c["sample_rows"]} for c in commits]}, flush=True)
if args.job:
    job = run_gcloud(["dataproc", "jobs", "describe", args.job, "--region=us-central1", "--format=json"], json_result=True)
    write_json("artifacts/full_cloud/" + args.job + "_latest.json", job)
    print({"job": args.job, "status": job["status"], "yarn": job.get("yarnApplications", [])}, flush=True)
    if args.log and job.get("driverOutputResourceUri"):
        uri = urlparse(job["driverOutputResourceUri"])
        logs = list(client.list_blobs(uri.netloc, prefix=uri.path.lstrip("/")))
        for blob in logs[-2:]:
            data = blob.download_as_bytes(start=max(0, blob.size - 16000)).decode("utf-8", errors="replace")
            print(data[-10000:], flush=True)
