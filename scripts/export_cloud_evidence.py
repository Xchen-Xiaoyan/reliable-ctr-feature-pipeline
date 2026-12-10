"""Export only measured analytical results and minimal resource metadata; no credentials."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import read_json, write_json

root = Path("artifacts")
summary_path = root / "cloud" / "day_summary.json"
if summary_path.exists():
    summary = read_json(summary_path)
else:
    summaries = sorted((root / "cloud" / "day_summary").glob("*.txt"))
    if len(summaries) != 1:
        raise ValueError("Expected exactly one completed analytical summary part")
    summary = json.loads(summaries[0].read_text(encoding="utf-8"))
manifest = read_json(root / "cloud_day_manifest.json")
independent = read_json(root / "cloud_day_independent.json")
io = read_json(root / "cloud_day_io.json")
if summary["application_id"] != io["application_id"]:
    raise AssertionError("Event log does not belong to this analytical run")
comparison = {"passed": summary["profile"]["impressions"] == independent["impressions"]
              and summary["profile"]["clicks"] == independent["clicks"],
              "scope": "One complete source day, every file", "source_date": summary["day"],
              "impressions": independent["impressions"], "clicks": independent["clicks"],
              "file_count": independent["file_count"], "source_revision": independent["revision"],
              "engines": ["Distributed Spark raw Parquet", "DuckDB over independently decoded raw labels"]}
if not comparison["passed"] or summary["source_file_count"] != independent["file_count"]:
    raise AssertionError("Whole-day independent verification failed")
if summary["source_revision"] != independent["revision"] or independent["days"] != [summary["day"]]:
    raise AssertionError("The independent result uses a different source revision or date")
attempts = []
for folder in [*sorted(root.glob("cloud_attempt*")), root / "cloud"]:
    name = folder.name
    path = folder / "cluster_created.json"
    if not path.exists():
        continue
    cluster = read_json(path)
    conf = cluster["config"]
    lifecycle = conf.get("lifecycleConfig", {})
    history = [{"state": s.get("state"), "stateStartTime": s.get("stateStartTime")} for s in cluster.get("statusHistory", [])]
    cleanup = (folder / "cleanup.log").read_text(encoding="utf-8", errors="replace") if (folder / "cleanup.log").exists() else ""
    attempts.append({"attempt": name, "cluster_uuid": cluster["clusterUuid"], "cluster_name": cluster["clusterName"],
                     "master_machine": conf["masterConfig"]["machineTypeUri"].split("/")[-1],
                     "worker_machine": conf["workerConfig"]["machineTypeUri"].split("/")[-1],
                     "workers": conf["workerConfig"]["numInstances"], "state_history": history,
                     "auto_delete_time": lifecycle.get("autoDeleteTime"),
                     "idle_delete_ttl": lifecycle.get("idleDeleteTtl"),
                     "cleanup_command_reported_deleted": "Deleted [" in cleanup})
remaining_clusters = read_json(root / "cloud" / "clusters_after.json")
remaining_vms = read_json(root / "cloud" / "instances_after.json")
cleanup_verified = not any(c.get("clusterName") == "ctr-day-bench-1104" for c in remaining_clusters) and not any(
    v.get("name", "").startswith("ctr-day-bench-1104-") for v in remaining_vms)
write_json(root / "cloud_day_comparison.json", comparison)
write_json(root / "cloud_export.json", {"exported_utc": datetime.now(timezone.utc).isoformat(),
    "analytical_summary": summary, "independent_counts": independent, "io_metrics": io,
    "successful_ingress": {"elapsed_seconds": manifest["elapsed_staging_seconds"],
        "reused_files": sum(f.get("reused", False) for f in manifest["files"]),
        "new_source_bytes": sum(f["size_bytes"] for f in manifest["files"] if not f.get("reused")),
        "complete_source_bytes": manifest["compressed_input_bytes"]},
    "comparison": comparison, "resource_attempts": attempts, "cleanup_verified": cleanup_verified,
    "cost_status": "Resource usage measured; settled cost awaits delayed Google Cloud Billing report"})
print({"passed": comparison["passed"], "rows": comparison["impressions"], "clicks": comparison["clicks"],
       "task_input_bytes": io["input_bytes"], "executors": io["executor_ids"], "cleanup_verified": cleanup_verified})
