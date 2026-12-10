"""Read-only cloud progress mirror and incremental independent checks on the host."""
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import time
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import BUCKET, local_storage_client
from ctr.common import read_json, write_json

client = local_storage_client()
folder = Path("artifacts/full_cloud")
cached = folder / "day_commits"
cached.mkdir(parents=True, exist_ok=True)
deadline = time.monotonic() + 8 * 3600
while time.monotonic() < deadline:
    try:
        changed = False
        for blob in client.list_blobs(BUCKET, prefix="full-v1/commits/"):
            if not blob.name.endswith(".json"):
                continue
            target = cached / Path(blob.name).name
            if not target.exists():
                write_json(target, json.loads(blob.download_as_text()))
                changed = True
        commits = sorted([read_json(p) for p in cached.glob("*.json")], key=lambda c: c["day"])
        if changed:
            write_json(folder / "commits.json", commits)
            subprocess.run([sys.executable, "scripts/analyze_full_results.py"], check=True)
            subprocess.run([sys.executable, "scripts/verify_full_cloud.py"], check=True)
            print({"utc": datetime.now(timezone.utc).isoformat(), "verified_source_dates": len(commits),
                "rows": sum(c["profile"]["impressions"] for c in commits)}, flush=True)
        write_json(folder / "progress_checked.json", {"checked_utc": datetime.now(timezone.utc).isoformat(), "committed_dates": len(commits)})
        status_path = folder / "workflow_status.json"
        if status_path.exists() and "completed" in read_json(status_path):
            print("Workflow ended; progress mirror stopped", flush=True)
            break
    except Exception as exc:
        # Bounded retries on transient read failures; the main workflow owns compute.
        print("Progress read/check requires retry: " + type(exc).__name__, flush=True)
    time.sleep(45)
