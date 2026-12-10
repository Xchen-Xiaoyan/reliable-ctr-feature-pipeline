"""Archive a finished failed controller and release only its own coordination marker."""
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, local_storage_client, run_gcloud
from ctr.common import read_json, write_json

client = local_storage_client()
bucket = client.bucket(BUCKET)
handoff = read_json("artifacts/full_cloud/controller_handoff.json")
execution = handoff["execution"]
record = run_gcloud(["run", "jobs", "executions", "describe", execution, "--region=us-central1", "--format=json"], json_result=True)
condition = next(c for c in record["status"]["conditions"] if c["type"] == "Completed")
if record["status"].get("runningCount", 0) or condition.get("status") not in ("True", "False"):
    raise ValueError("Controller is still running; do not change ownership")
state = json.loads(bucket.blob("full-v1/controller-evidence/workflow_status.json").download_as_text())
if state.get("completed") is not False or state.get("controller_execution") != execution:
    raise ValueError("Controller state is not a failed instance owned by this handoff")
folder = Path("artifacts/full_cloud/controller_attempts") / execution
write_json(folder / "workflow_status.json", state)
write_json(folder / "execution.json", record)
for file in folder.glob("*.json"):
    bucket.blob("full-v1/controller-attempts/" + execution + "/" + file.name).upload_from_filename(str(file), checksum="md5")
for file in Path("artifacts/full_cloud/resources").rglob("*.json"):
    bucket.blob("full-v1/controller-evidence/resources/" + file.relative_to("artifacts/full_cloud/resources").as_posix()).upload_from_filename(str(file), checksum="md5")
owner = bucket.get_blob("full-v1/controller_owner.json")
if owner and json.loads(owner.download_as_text())["execution"] == execution:
    owner.delete(if_generation_match=owner.generation)
    print("Archived finished failed controller; its coordination marker is released", flush=True)
else:
    raise ValueError("Coordination marker differs; left unchanged")
