"""Run the authorized cloud publisher and persist its exact verification results."""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import read_json, write_json
from ctr.gcp import BUCKET, PROJECT, local_storage_client, run_gcloud

region = "us-central1"
service_account = "ctr-final-demo@" + PROJECT + ".iam.gserviceaccount.com"
job_name = "ctr-final-serving"
metadata = read_json("artifacts/full_cloud/final_app_build.json")
build = run_gcloud(["builds", "describe", metadata["build"]["id"], "--region=" + region,
                   "--format=json"], json_result=True)
if build["status"] != "SUCCESS":
    raise RuntimeError("Cloud image is not ready: " + build["status"])
digest = next(i["digest"] for i in build["results"]["images"] if i["name"] == metadata["image"])
image = metadata["image"].rsplit(":", 1)[0] + "@" + digest
run_gcloud(["storage", "buckets", "add-iam-policy-binding", "gs://" + BUCKET,
            "--member=serviceAccount:" + service_account, "--role=roles/storage.objectViewer", "--condition=None", "--quiet"])
condition = ("title=ctr-final-serving-evidence,expression=resource.name.startsWith('projects/_/buckets/"
             + BUCKET + "/objects/final-demo-evidence/')")
run_gcloud(["storage", "buckets", "add-iam-policy-binding", "gs://" + BUCKET,
            "--member=serviceAccount:" + service_account, "--role=roles/storage.objectCreator",
            "--condition=" + condition, "--quiet"])
jobs = run_gcloud(["run", "jobs", "list", "--region=" + region, "--format=json"], json_result=True)
verb = "update" if any(j["metadata"]["name"].split("/")[-1] == job_name for j in jobs) else "create"
job = run_gcloud(["run", "jobs", verb, job_name, "--region=" + region, "--image=" + image,
    "--service-account=" + service_account, "--tasks=1", "--parallelism=1", "--max-retries=0",
    "--task-timeout=10m", "--cpu=1", "--memory=1Gi", "--command=python", "--args=cloud_publish.py",
    "--network=ctr-final-demo-net", "--subnet=ctr-final-demo-subnet", "--vpc-egress=all-traffic",
    "--set-env-vars=CTR_USE_ADC=1,CTR_MONGODB_DATABASE=ctr_final_full",
    "--set-secrets=CTR_MONGODB_URI=ctr-final-atlas-uri:latest", "--labels=purpose=ctr-final-demo",
    "--format=json", "--quiet"], json_result=True)
execution = run_gcloud(["run", "jobs", "execute", job_name, "--region=" + region,
                       "--async", "--format=json"], json_result=True)
name = execution["metadata"]["name"]
print({"execution": name, "status": "started"}, flush=True)
write_json("artifacts/full_cloud/cloud_serving_execution.json", execution)
for _ in range(40):
    state = run_gcloud(["run", "jobs", "executions", "describe", name, "--region=" + region,
                       "--format=json"], json_result=True)
    condition = next((c for c in state.get("status", {}).get("conditions", []) if c.get("type") == "Completed"), {})
    if condition.get("status") == "False":
        write_json("artifacts/full_cloud/cloud_serving_failed.json", state)
        raise RuntimeError("Cloud serving execution failed. Inspect sanitized application logs.")
    if condition.get("status") == "True":
        client = local_storage_client()
        prefix = "final-demo-evidence/" + name + "/"
        for blob in client.list_blobs(BUCKET, prefix=prefix):
            target = Path("artifacts/final_evidence/cloud_serving") / Path(blob.name).name
            target.parent.mkdir(parents=True, exist_ok=True)
            blob.download_to_filename(target)
        proof = read_json("artifacts/final_evidence/cloud_serving/atlas_verification.json")
        assert proof["passed"] and proof["verified_days"] == 24 and proof["feature_keys_verified"] == 1736
        write_json("artifacts/final_evidence/cloud_serving/execution.json", state)
        print({"passed": True, "execution": name, "verified_days": 24, "feature_keys_verified": 1736})
        break
    time.sleep(10)
else:
    raise TimeoutError("Cloud publisher is still running. Inspect this exact execution before retrying.")
