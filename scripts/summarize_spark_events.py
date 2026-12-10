"""Summarize real Spark event logs without exporting Spark environment values."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import write_json

p = argparse.ArgumentParser()
p.add_argument("paths", nargs="+")
p.add_argument("--output", default="artifacts/cloud_day_io.json")
p.add_argument("--allow-incomplete", action="store_true", help="Failed applications only; report a labelled lower bound")
args = p.parse_args()
totals = {"task_attempts": 0, "input_bytes": 0, "input_records": 0,
          "shuffle_read_bytes": 0, "shuffle_write_bytes": 0, "executor_run_time_ms": 0,
          "memory_spill_bytes": 0, "disk_spill_bytes": 0}
apps = set()
executors = set()
stages = set()
ended = False
for name in args.paths:
    with Path(name).open(encoding="utf-8") as handle:
        for line in handle:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                if args.allow_incomplete and not line.endswith("\n"):
                    break
                raise
            if e.get("Event") == "SparkListenerApplicationStart":
                apps.add(e["App ID"])
            if e.get("Event") == "SparkListenerApplicationEnd":
                ended = True
            if e.get("Event") != "SparkListenerTaskEnd":
                continue
            m = e.get("Task Metrics", {})
            input_metrics = m.get("Input Metrics", {})
            shuffle_read = m.get("Shuffle Read Metrics", {})
            totals["task_attempts"] += 1
            totals["input_bytes"] += input_metrics.get("Bytes Read", 0)
            totals["input_records"] += input_metrics.get("Records Read", 0)
            totals["shuffle_read_bytes"] += shuffle_read.get("Remote Bytes Read", 0) + shuffle_read.get("Local Bytes Read", 0)
            totals["shuffle_write_bytes"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
            totals["executor_run_time_ms"] += m.get("Executor Run Time", 0)
            totals["memory_spill_bytes"] += m.get("Memory Bytes Spilled", 0)
            totals["disk_spill_bytes"] += m.get("Disk Bytes Spilled", 0)
            executors.add(e.get("Task Info", {}).get("Executor ID"))
            stages.add(e["Stage ID"])
if len(apps) != 1 or (not ended and not args.allow_incomplete):
    raise ValueError("Provide completed uncompressed event log(s) for exactly one Spark application")
write_json(args.output, {**totals, "application_id": next(iter(apps)), "executor_ids": sorted(x for x in executors if x),
                        "stages": len(stages), "application_end_seen": ended,
                        "incomplete_log": not ended,
                        "metric_scope": "Available completed task attempts; lower bound after an unfinalized application failure" if not ended else "Completed application, all recorded task attempts",
                        "definition": "Sum over all task attempts, including retries; task-reported input bytes are not billed network traffic"})
print(totals)
