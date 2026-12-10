"""Collect the small, public-benchmark evidence used by the final app and slides."""
import json
from pathlib import Path
import shutil
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import read_json, write_json

root = Path("artifacts/full_cloud")
out = Path("artifacts/final_evidence")
out.mkdir(exist_ok=True)
commits = read_json(root / "commits.json")
independent = read_json(root / "independent_summary.json")
atlas = read_json(root / "atlas_verification.json")
models = read_json(root / "model_metrics.json")
assert len(commits) == 24 and independent["complete_24_days"] and atlas["verified_days"] == 24
assert independent["impressions"] == atlas["impressions"] == sum(c["profile"]["impressions"] for c in commits)
assert independent["clicks"] == atlas["clicks"] == sum(c["profile"]["clicks"] for c in commits)
assert sum(c["source_file_count"] for c in commits) == independent["file_count"] == 6027
for name in ["commits.json", "independent_summary.json", "atlas_verification.json", "restart_verification.json",
             "model_metrics.json", "workflow_status.json", "replay_identity.json", "replay_batches.json"]:
    shutil.copy2(root / name, out / name)
for folder in ["analytics", "queries", "io", "resources"]:
    for p in (root / folder).rglob("*"):
        if p.is_file() and p.suffix in [".json", ".csv", ".parquet"]:
            target = out / p.relative_to(root)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(p, target)
daily = pd.read_csv(root / "analytics/daily_drift.csv")
concentration = pd.read_csv(root / "analytics/feature_concentration.csv")
drift = pd.read_csv(root / "analytics/feature_distribution_drift.csv")
quality = pd.read_csv(root / "analytics/missingness.csv")
numeric = []
for feature, quantiles in models["quantiles_sample_only"].items():
    numeric.append({"feature": feature, "sample_p50": quantiles[1], "sample_p95": quantiles[2],
                    "sample_p99": quantiles[3],
                    "full_min": min(c["profile"][feature + "__min"] for c in commits),
                    "full_max": max(c["profile"][feature + "__max"] for c in commits)})
pd.DataFrame(numeric).to_csv(out / "analytics/numeric_profile.csv", index=False)
io = [read_json(p) for p in (root / "io").glob("*.json")]
summary = {
    "dates": 24, "files": independent["file_count"], "impressions": independent["impressions"],
    "clicks": independent["clicks"], "source_bytes": sum(c["declared_compressed_input_bytes"] for c in commits),
    "released_sample_ctr": independent["clicks"] / independent["impressions"],
    "daily_ctr_min": daily.loc[daily.sample_ctr.idxmin()].to_dict(),
    "daily_ctr_max": daily.loc[daily.sample_ctr.idxmax()].to_dict(),
    "daily_volume_min": int(daily.impressions.min()), "daily_volume_max": int(daily.impressions.max()),
    "largest_distribution_change": drift.sort_values("total_variation_distance", ascending=False).iloc[0].to_dict(),
    "largest_values": concentration.groupby("feature").first().reset_index().to_dict("records"),
    "missingness_top5": quality.head(5).to_dict("records"),
    "task_input_bytes_in_recorded_full_run_apps": sum(x.get("input_bytes") or 0 for x in io),
    "io_scope": "Nine full-run Spark applications, including failed attempts. Baseline attempts are additional. Task reads include repeated scans and are not network billing bytes.",
    "io_lower_bound": any(x.get("incomplete_log") or x.get("unavailable_after_failure") for x in io),
    "model_sample_rows": models["total_sample_rows"], "model_sample_fraction": models["sample_fraction"],
    "test_metrics": [x for x in models["metrics"] if x["split"] == "test"],
}
write_json(out / "summary.json", summary)
print(json.dumps(summary, indent=2))
