import json
from pathlib import Path
import subprocess
import sys


def test_event_metrics_include_retry_work_without_exporting_environment(tmp_path):
    path = tmp_path / "events.jsonl"
    events = [{"Event": "SparkListenerApplicationStart", "App ID": "application_test"},
              {"Event": "SparkListenerEnvironmentUpdate", "Environment Details": {"private": "must-not-export"}}]
    for n in (10, 7):
        events.append({"Event": "SparkListenerTaskEnd", "Stage ID": 1,
                       "Task Info": {"Executor ID": "1"},
                       "Task Metrics": {"Input Metrics": {"Bytes Read": n, "Records Read": 3},
                                        "Executor Run Time": 12}})
    events.append({"Event": "SparkListenerApplicationEnd"})
    path.write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")
    output = tmp_path / "summary.json"
    script = Path(__file__).resolve().parents[1] / "scripts" / "summarize_spark_events.py"
    subprocess.run([sys.executable, str(script), str(path), "--output", str(output)], check=True)
    result = json.loads(output.read_text(encoding="utf-8"))
    assert result["input_bytes"] == 17
    assert result["task_attempts"] == 2
    assert result["executor_ids"] == ["1"]
    assert "must-not-export" not in output.read_text(encoding="utf-8")
    path.write_text("\n".join(json.dumps(e) for e in events[:-1]), encoding="utf-8")
    refused = subprocess.run([sys.executable, str(script), str(path), "--output", str(output)], capture_output=True)
    assert refused.returncode != 0
    subprocess.run([sys.executable, str(script), str(path), "--output", str(output), "--allow-incomplete"], check=True)
    partial = json.loads(output.read_text(encoding="utf-8"))
    assert partial["incomplete_log"] is True and partial["application_end_seen"] is False
    assert partial["input_bytes"] == 17 and "lower bound" in partial["metric_scope"]
