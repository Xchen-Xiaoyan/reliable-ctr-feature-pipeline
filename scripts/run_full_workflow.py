"""Continue authorized cloud work; preserve state and always clean owned compute.

Invoke locally under WSL after the bounded two-date pilot was submitted. No
credentials are uploaded. All source/result objects remain private in GCS.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import time
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, local_storage_client, run_gcloud, create_full_cluster
from ctr.common import read_json, write_json

p = argparse.ArgumentParser()
p.add_argument("--pilot-job", required=True)
p.add_argument("--cluster", default="ctr-full-1104")
p.add_argument("--resume-job", help="Adopt an already running owned source job before submitting another")
p.add_argument("--skip-atlas", action="store_true", help="For the keyless cloud controller; Atlas credentials stay on the host")
p.add_argument("--remote-evidence", action="store_true", help="Persist small results to the existing private bucket")
p.add_argument("--probe-only", action="store_true", help="Check ADC and read-only SDK access; do not control compute")
args = p.parse_args()
root = Path("artifacts/full_cloud")
root.mkdir(exist_ok=True)
client = local_storage_client()
bucket = client.bucket(BUCKET)
status = {"started_utc": datetime.now(timezone.utc).isoformat(), "cluster": args.cluster, "steps": []}

def save():
    write_json(root / "workflow_status.json", status)
    if args.remote_evidence:
        bucket.blob("full-v1/controller-evidence/workflow_status.json").upload_from_filename(str(root / "workflow_status.json"), checksum="md5")

def persist_evidence():
    if args.remote_evidence:
        for path in root.rglob("*"):
            if path.is_file() and path.suffix in (".json", ".csv", ".parquet"):
                bucket.blob("full-v1/controller-evidence/" + path.relative_to(root).as_posix()).upload_from_filename(str(path), checksum="md5")

def collect_io(job, label):
    applications = sorted(set(re.findall(r"application_\d+_\d+", json.dumps(job.get("yarnApplications", [])))))
    for application in applications:
        target = root / "io" / (application + ".json")
        if target.exists():
            continue
        event = bucket.get_blob("events/" + application)
        if event is None:
            if job["status"]["state"] == "DONE":
                raise RuntimeError("Completed Spark event log is not finalized yet: " + application)
            event = bucket.get_blob("events/" + application + ".inprogress")
        if event is None:
            write_json(target, {"application_id": application, "job_id": job["reference"]["jobId"], "phase": label,
                "input_bytes": None, "unavailable_after_failure": True, "metric_scope": "No surviving event log; not counted as zero bytes"})
            continue
        folder = root / "events"
        folder.mkdir(exist_ok=True)
        path = folder / application
        event.download_to_filename(path)
        parser_args = [sys.executable, "scripts/summarize_spark_events.py", str(path), "--output", str(target)]
        if job["status"]["state"] != "DONE":
            parser_args.append("--allow-incomplete")
        subprocess.run(parser_args, check=True)
        metric = read_json(target)
        metric.update(job_id=job["reference"]["jobId"], phase=label)
        write_json(target, metric)

def wait_job(job_id, label, allow_failure=False):
    status["active_job"] = job_id
    status["active_step"] = label
    save()
    previous = None
    while True:
        job = run_gcloud(["dataproc", "jobs", "describe", job_id, "--region=us-central1", "--format=json"], json_result=True)
        write_json(root / (job_id + "_latest.json"), job)
        state = job["status"]["state"]
        if state != previous:
            print(f"{label}: {state} ({job_id})", flush=True)
            previous = state
        if state in ("DONE", "ERROR", "CANCELLED", "ATTEMPT_FAILURE"):
            status["steps"].append({"step": label, "job_id": job_id, "state": state, "finished_utc": datetime.now(timezone.utc).isoformat()})
            try:
                collect_io(job, label)
            except Exception as exc:
                status.setdefault("io_pending", {})[job_id] = type(exc).__name__
            save()
            persist_evidence()
            if state == "DONE" or allow_failure:
                return job
            raise RuntimeError(f"{label} failed: {job['status']}")
        time.sleep(20)

def submit(script, arguments):
    archive_path = root / "workflow_code.zip"
    with zipfile.ZipFile(archive_path, "w", zipfile.ZIP_DEFLATED) as archive:
        for source in Path("ctr").glob("*.py"):
            archive.write(source, source.as_posix())
    path = Path(script)
    build = hashlib.sha256(archive_path.read_bytes() + path.read_bytes()).hexdigest()[:16]
    prefix = "code/workflow/" + build
    for source in [archive_path, path]:
        bucket.blob(prefix + "/" + source.name).upload_from_filename(str(source), checksum="md5")
    base = f"gs://{BUCKET}/{prefix}"
    job = run_gcloud(["dataproc", "jobs", "submit", "pyspark", base + "/" + path.name,
        "--cluster=" + args.cluster, "--region=us-central1", "--py-files=" + base + "/" + archive_path.name,
        "--properties=spark.driver.memory=4g", "--async", "--format=json", "--", *arguments], json_result=True)
    write_json(root / (job["reference"]["jobId"] + ".json"), job)
    return job["reference"]["jobId"]

def cleanup_cluster():
    cluster = run_gcloud(["dataproc", "clusters", "describe", args.cluster, "--region=us-central1", "--format=json"], json_result=True)
    if cluster["clusterName"] != args.cluster or cluster.get("labels", {}).get("purpose") != "ctr-final-full":
        raise ValueError("Refuse to delete a cluster without this workflow's exact name and purpose")
    folder = root / "resources" / cluster["clusterUuid"]
    folder.mkdir(parents=True, exist_ok=True)
    write_json(folder / "before_cleanup.json", cluster)
    print("Cleaning owned temporary cluster generation " + cluster["clusterUuid"], flush=True)
    run_gcloud(["dataproc", "clusters", "delete", args.cluster, "--region=us-central1", "--quiet"], timeout=600)
    remaining = run_gcloud(["compute", "instances", "list", "--filter=name~" + args.cluster, "--format=json"], json_result=True)
    write_json(folder / "instances_after.json", remaining)
    if any(v.get("name", "").startswith(args.cluster + "-") for v in remaining):
        raise RuntimeError("Old generation VMs have not been removed")
    write_json(folder / "cleanup_verified.json", {"passed": True, "cluster_uuid": cluster["clusterUuid"], "utc": datetime.now(timezone.utc).isoformat()})

def rotate_cluster():
    cleanup_cluster()
    created = create_full_cluster(args.cluster)
    write_json(root / "resources" / created["clusterUuid"] / "created.json", created)
    print("Fresh bounded cluster is ready", flush=True)

def ensure_cluster():
    clusters = run_gcloud(["dataproc", "clusters", "list", "--region=us-central1", "--format=json"], json_result=True)
    existing = next((c for c in clusters if c["clusterName"] == args.cluster), None)
    if existing is None:
        status["active_step"] = "create bounded cluster"
        save()
        created = create_full_cluster(args.cluster)
        write_json(root / "resources" / created["clusterUuid"] / "created.json", created)
    elif existing["status"]["state"] != "RUNNING":
        raise RuntimeError("Owned cluster is not ready: " + existing["status"]["state"])

def run_phase(script, arguments, label):
    for attempt in range(3):
        try:
            ensure_cluster()
            job_id = submit(script, arguments)
            return wait_job(job_id, label + f" (attempt {attempt + 1})")
        except Exception as exc:
            status.setdefault("phase_failures", []).append({"phase": label, "attempt": attempt + 1, "error": str(exc)})
            save()
            if attempt == 2:
                raise
            print(label + ": retrying from durable day/batch commits", flush=True)
            time.sleep(10)

if args.probe_only:
    probe_job = run_gcloud(["dataproc", "jobs", "describe", args.pilot_job, "--region=us-central1", "--format=json"], json_result=True)
    probe = {"passed": True, "build_id": os.environ.get("CTR_BUILD_ID"),
        "checked_utc": datetime.now(timezone.utc).isoformat(), "pilot_job_state": probe_job["status"]["state"],
        "authentication": "Existing project service identity through ADC; no user credentials in image"}
    bucket.blob("full-v1/controller-evidence/probe-" + os.environ.get("CTR_BUILD_ID", "unknown") + ".json").upload_from_string(json.dumps(probe), content_type="application/json")
    print(probe, flush=True)
    sys.exit(0)

if args.remote_evidence:
    owner = {"execution": os.environ.get("CLOUD_RUN_EXECUTION", "local"), "started_utc": status["started_utc"]}
    bucket.blob("full-v1/controller_owner.json").upload_from_string(json.dumps(owner), content_type="application/json", if_generation_match=0)
    status["controller_execution"] = owner["execution"]

try:
    wait_job(args.pilot_job, "two-date optimized pilot")
    baseline = read_json("artifacts/cloud/day_summary.json")
    first = json.loads(bucket.blob("full-v1/commits/2015-02-15.json").download_as_text())
    for key, expected in baseline["profile"].items():
        if key.endswith("__approx_distinct"):
            continue  # The optimized run intentionally postpones HLL to its labelled EDA sample.
        if first["profile"].get(key) != expected:
            raise AssertionError("Optimized full-input profile differs from complete-day baseline: " + key)
    status["pilot_full_profile_matches_baseline"] = True
    save()
    print("Pilot exact full-input profile agrees with baseline; proceeding to all 24 dates", flush=True)
    if args.resume_job:
        prior = wait_job(args.resume_job, "adopt existing source chunk", allow_failure=True)
        if prior["status"]["state"] != "DONE":
            status["resuming_after_previous_failure"] = args.resume_job
            save()
    ensure_cluster()
    # The source catalog is public, revision-pinned metadata; no private files.
    bucket.blob("code/workflow/source_catalog.json").upload_from_filename("artifacts/source_catalog.json", checksum="md5")
    all_days = sorted(d["day"] for d in read_json("artifacts/source_summary.json")["days"])
    # Six-date jobs preserve progress. Rotate after two chunks so that no long
    # phase depends on extending the four-hour hard cluster lifetime.
    for chunk_index in range(4):
        chunk = all_days[chunk_index * 6:(chunk_index + 1) * 6]
        done = {Path(b.name).stem for b in client.list_blobs(BUCKET, prefix="full-v1/commits/") if b.name.endswith(".json")}
        if set(chunk) <= done:
            print("All chunk dates already committed: " + ", ".join(chunk), flush=True)
            continue
        if chunk_index == 2:
            rotate_cluster()
        run_phase("scripts/cloud_full_job.py", ["--catalog=gs://" + BUCKET + "/code/workflow/source_catalog.json", "--bucket=" + BUCKET, "--days", *chunk],
            f"full-source batch dates {chunk_index * 6 + 1}-{(chunk_index + 1) * 6}")
    commits = [json.loads(b.download_as_text()) for b in client.list_blobs(BUCKET, prefix="full-v1/commits/") if b.name.endswith(".json")]
    expected_days = sorted(d["day"] for d in read_json("artifacts/source_summary.json")["days"])
    if sorted(c["day"] for c in commits) != expected_days:
        raise AssertionError("Batch did not cover every source day")
    write_json(root / "commits.json", sorted(commits, key=lambda c: c["day"]))
    subprocess.run([sys.executable, "scripts/analyze_full_results.py"], check=True)
    # Independent raw-label verification runs on the host, concurrently with replay.
    independent_log = (root / "independent_verify.log").open("w")
    independent = subprocess.Popen([sys.executable, "scripts/verify_full_cloud.py"], stdout=independent_log, stderr=subprocess.STDOUT)
    rotate_cluster()
    run_phase("scripts/cloud_replay_job.py", ["--bucket=" + BUCKET], "all-24-date structured streaming replay")
    run_phase("scripts/cloud_model_job.py", ["--bucket=" + BUCKET], "chronological sampled model study")
    verification_code = independent.wait()
    for retry in range(2):
        if verification_code == 0:
            break
        verification_code = subprocess.run([sys.executable, "scripts/verify_full_cloud.py"], stdout=independent_log, stderr=subprocess.STDOUT).returncode
    if verification_code != 0:
        raise RuntimeError("Independent raw-label verification failed after bounded retries; see local log")
    independent_log.close()
    bucket.blob("models-full-v1/metrics.json").download_to_filename(root / "model_metrics.json")
    bucket.blob("replay-full-v1/restart_verification.json").download_to_filename(root / "restart_verification.json")
    # Reconcile delayed event finalization, including failed task/job attempts.
    for record in status["steps"]:
        job = run_gcloud(["dataproc", "jobs", "describe", record["job_id"], "--region=us-central1", "--format=json"], json_result=True)
        collect_io(job, record["step"])
    status["io_pending"] = {}
    if not args.skip_atlas:
        subprocess.run([sys.executable, "scripts/with_atlas.py", "--env-file", "../../A4/.private/atlas.env", "--module", "ctr.full_serving"],
            env={**__import__('os').environ, "CTR_MONGODB_DATABASE": "ctr_final_full"}, check=True)
    status["atlas_serving_pending"] = args.skip_atlas
    status["completed"] = True
except Exception as exc:
    status["completed"] = False
    status["error"] = str(exc)
    print("Workflow stopped with preserved state: " + str(exc), flush=True)
finally:
    try:
        save()
    except Exception as exc:
        print("Status persistence before cleanup failed: " + type(exc).__name__, flush=True)
    try:
        cleanup_cluster()
    except Exception as exc:
        status["cleanup_note"] = str(exc)
    status["finished_utc"] = datetime.now(timezone.utc).isoformat()
    save()
    persist_evidence()
if not status.get("completed"):
    sys.exit(1)
