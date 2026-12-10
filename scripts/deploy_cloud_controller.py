"""Probe the keyless Cloud Run controller, then explicitly hand off this owned workflow."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import sys
import time
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, PROJECT, local_storage_client, run_gcloud
from ctr.common import read_json, write_json

p = argparse.ArgumentParser()
p.add_argument("mode", choices=["probe", "handoff"])
args = p.parse_args()
metadata = read_json("artifacts/full_cloud/controller_build.json")
build = run_gcloud(["builds", "describe", metadata["build"]["id"], "--region=us-central1", "--format=json"], json_result=True)
if build["status"] != "SUCCESS":
    raise RuntimeError("Controller image is not ready: " + build["status"])
digest = next(i["digest"] for i in build["results"]["images"] if i["name"] == metadata["image"])
image = metadata["image"].rsplit(":", 1)[0] + "@" + digest
client = local_storage_client()
bucket = client.bucket(BUCKET)
name = "ctr-final-controller-1104"
pilot = "f7654fd2f20c4cc18800e5f98260c2ef"

def execute():
    result = run_gcloud(["run", "jobs", "execute", name, "--region=us-central1", "--async", "--format=json"], json_result=True)
    execution = result["metadata"]["name"]
    write_json("artifacts/full_cloud/controller_execution_" + args.mode + ".json", result)
    return execution

if bucket.blob("full-v1/controller_owner.json").exists():
    raise RuntimeError("A remote controller owner already exists; inspect it before another execution")

if args.mode == "probe":
    jobs = run_gcloud(["run", "jobs", "list", "--region=us-central1", "--format=json"], json_result=True)
    verb = "update" if any(j["metadata"]["name"].split("/")[-1] == name for j in jobs) else "create"
    result = run_gcloud(["run", "jobs", verb, name, "--region=us-central1", "--image=" + image,
        "--service-account=708232495504-compute@developer.gserviceaccount.com",
        "--tasks=1", "--parallelism=1", "--cpu=1", "--memory=2Gi", "--task-timeout=5m", "--max-retries=0",
        "--labels=purpose=ctr-final-controller", "--set-env-vars=CTR_BUILD_ID=" + metadata["build_id"] + ",CLOUDSDK_CORE_DISABLE_PROMPTS=1",
        "--args=--pilot-job," + pilot + ",--probe-only", "--format=json", "--quiet"], json_result=True, timeout=300)
    write_json("artifacts/full_cloud/controller_job_probe.json", result)
    execution = execute()
    print({"probe_execution": execution, "state": "started"}, flush=True)
    for _ in range(36):
        status = run_gcloud(["run", "jobs", "executions", "describe", execution, "--region=us-central1", "--format=json"], json_result=True)
        condition = next((c for c in status.get("status", {}).get("conditions", []) if c.get("type") == "Completed"), {})
        if condition.get("status") == "True":
            proof = json.loads(bucket.blob("full-v1/controller-evidence/probe-" + metadata["build_id"] + ".json").download_as_text())
            if proof.get("passed") is not True or proof.get("build_id") != metadata["build_id"]:
                raise AssertionError("Probe proof differs from this exact build")
            write_json("artifacts/full_cloud/controller_probe_passed.json", proof)
            print(proof, flush=True)
            break
        if condition.get("status") == "False":
            write_json("artifacts/full_cloud/controller_probe_failed.json", status)
            raise RuntimeError("Read-only controller probe failed: " + condition.get("message", "inspect Cloud Run execution logs"))
        time.sleep(10)
    else:
        raise TimeoutError("Cloud Run probe did not complete within its bounded window")
else:
    proof = read_json("artifacts/full_cloud/controller_probe_passed.json")
    if not proof.get("passed") or proof["build_id"] != metadata["build_id"]:
        raise ValueError("Probe this exact image before handing off")
    state = read_json("artifacts/full_cloud/workflow_status.json")
    active = state["active_job"]
    job = run_gcloud(["dataproc", "jobs", "describe", active, "--region=us-central1", "--format=json"], json_result=True)
    if job["placement"]["clusterName"] != "ctr-full-1104":
        raise ValueError("Refuse to adopt another cluster's job")
    # Updating this job's arguments does not execute it. The local owner stays
    # active until the exact build and current source-job adoption are ready.
    result = run_gcloud(["run", "jobs", "update", name, "--region=us-central1", "--task-timeout=8h", "--max-retries=0",
        "--args=--pilot-job," + pilot + ",--resume-job," + active + ",--skip-atlas,--remote-evidence", "--format=json", "--quiet"], json_result=True)
    write_json("artifacts/full_cloud/controller_job_handoff.json", result)
    stopped = []
    for path in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            argv = path.read_bytes().split(b"\0")
        except (OSError, PermissionError):
            continue
        if b"scripts/run_full_workflow.py" in argv and pilot.encode() in argv:
            pid = int(path.parent.name)
            os.kill(pid, signal.SIGKILL)
            stopped.append(pid)
    execution = execute()
    handoff = {"execution": execution, "adopted_source_job": active, "image": image,
        "stopped_local_controller_pids": stopped, "handoff_utc": datetime.now(timezone.utc).isoformat(),
        "task_timeout": "8 hours", "cluster_hard_lifetime": "4 hours per generation",
        "atlas_credentials_uploaded": False}
    write_json("artifacts/full_cloud/controller_handoff.json", handoff)
    print(handoff, flush=True)
