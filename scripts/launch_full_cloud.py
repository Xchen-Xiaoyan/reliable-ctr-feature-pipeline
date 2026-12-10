"""Submit bounded, resumable course work through the existing authorized SDK."""
import argparse
import hashlib
from datetime import datetime, timezone
from pathlib import Path
import sys
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, PROJECT, local_storage_client, run_gcloud, create_full_cluster
from ctr.common import write_json

p = argparse.ArgumentParser()
p.add_argument("--days", nargs="*", default=["2015-02-15", "2015-02-16"])
p.add_argument("--cluster", default="ctr-full-1104")
args = p.parse_args()
out = Path("artifacts/full_cloud")
out.mkdir(parents=True, exist_ok=True)
client = local_storage_client()
bucket = client.bucket(BUCKET)
with zipfile.ZipFile(out / "ctr_code.zip", "w", zipfile.ZIP_DEFLATED) as archive:
    for path in Path("ctr").glob("*.py"):
        archive.write(path, path.as_posix())
build_id = hashlib.sha256((out / "ctr_code.zip").read_bytes() + Path("scripts/cloud_full_job.py").read_bytes()).hexdigest()[:16]
prefix = "code/full-v1/" + build_id
for source in [out / "ctr_code.zip", Path("scripts/cloud_full_job.py"), Path("artifacts/source_catalog.json")]:
    bucket.blob(prefix + "/" + source.name).upload_from_filename(str(source), checksum="md5")
clusters = run_gcloud(["dataproc", "clusters", "list", "--region=us-central1", "--format=json"], json_result=True)
existing = next((c for c in clusters if c["clusterName"] == args.cluster), None)
if existing is None:
    print("Creating trial-credit cluster: 8 vCPUs, 4-hour hard lifetime", flush=True)
    created = create_full_cluster(args.cluster)
    write_json(out / "cluster_created.json", created)
else:
    if existing["status"]["state"] != "RUNNING":
        raise RuntimeError("Owned cluster is not ready: " + existing["status"]["state"])
    write_json(out / "cluster_reused.json", existing)
base = f"gs://{BUCKET}/{prefix}"
job_args = ["dataproc", "jobs", "submit", "pyspark", base + "/cloud_full_job.py",
    "--region=us-central1", "--cluster=" + args.cluster, "--py-files=" + base + "/ctr_code.zip",
    "--properties=spark.driver.memory=4g", "--async", "--format=json", "--",
    "--catalog=" + base + "/source_catalog.json", "--bucket=" + BUCKET]
if args.days:
    job_args += ["--days", *args.days]
job = run_gcloud(job_args, json_result=True, timeout=180)
job_id = job["reference"]["jobId"]
write_json(out / (job_id + ".json"), {"submitted_utc": datetime.now(timezone.utc).isoformat(), "job": job, "days": args.days})
print({"job_id": job_id, "cluster": args.cluster, "days": args.days, "max_cluster_lifetime": "4 hours"}, flush=True)
