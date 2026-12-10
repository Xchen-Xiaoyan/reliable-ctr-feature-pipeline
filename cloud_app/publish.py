"""Cloud execution of the committed-stream publisher and MQL/SQL check."""
import json
import os
from pathlib import Path

from pymongo.errors import PyMongoError

from ctr.full_serving import publish
from ctr.final_queries import main as run_queries
from ctr.gcp import BUCKET, local_storage_client


def main():
    os.environ["CTR_USE_ADC"] = "1"
    publish()
    run_queries()
    bucket = local_storage_client().bucket(BUCKET)
    execution = os.environ["CLOUD_RUN_EXECUTION"]
    proof = json.loads(Path("artifacts/full_cloud/atlas_verification.json").read_text())
    proof.update(cloud_execution=execution, publisher="Cloud Run with Secret Manager and static VPC egress")
    outputs = {"atlas_verification.json": proof}
    for name in ["verification.json", "atlas_daily_totals.json", "atlas_historical_lookup.json"]:
        outputs[name] = json.loads((Path("artifacts/final_evidence/queries") / name).read_text())
    for name, record in outputs.items():
        bucket.blob("final-demo-evidence/" + execution + "/" + name).upload_from_string(
            json.dumps(record), content_type="application/json", if_generation_match=0
        )
    print({"passed": True, "cloud_execution": execution, "verified_days": proof["verified_days"],
           "feature_keys": proof["feature_keys_verified"], "evidence_prefix": "final-demo-evidence/" + execution})


if __name__ == "__main__":
    try:
        main()
    except PyMongoError as exc:
        raise SystemExit("Atlas cloud check failed: " + type(exc).__name__) from None
