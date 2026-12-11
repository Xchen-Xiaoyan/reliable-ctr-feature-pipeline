#!/usr/bin/env bash
# Dedicated bounded-resource benchmark, explicit resource names and maximum cluster lifetime.
set -euo pipefail
project_id=adsp32030-a1-510619
region=us-central1
cluster=ctr-day-bench-1104
bucket=gs://adsp32030-a1-510619-ctr-final
code_prefix="$bucket/code/bench-20261104"
mkdir -p artifacts/cloud
created=0
cleanup() {
  exit_code=$?
  if [[ "$exit_code" != 0 && "${CTR_KEEP_ON_FAILURE:-0}" == 1 && "$created" == 1 ]]; then
    printf 'Owned cluster retained temporarily for active debugging; 60-minute maximum lifetime still applies.\n'
    return
  fi
  if [[ "$created" == 1 ]]; then
    gcloud dataproc clusters describe "$cluster" --project="$project_id" --region="$region" --format=json > artifacts/cloud/cluster_before_cleanup.json || true
    gcloud dataproc clusters delete "$cluster" --project="$project_id" --region="$region" --quiet > artifacts/cloud/cleanup.log 2>&1 || true
  fi
}
trap cleanup EXIT

# Only project-authored code and public source metadata are uploaded.
.venv/bin/python - <<'PY'
import zipfile
from pathlib import Path
with zipfile.ZipFile('ctr_code.zip', 'w', zipfile.ZIP_DEFLATED) as out:
    for p in Path('ctr').glob('*.py'):
        out.write(p, p.as_posix())
PY
gcloud storage cp ctr_code.zip scripts/cloud_stage_job.py scripts/cloud_day_job.py artifacts/source_catalog.json "$code_prefix/" > artifacts/cloud/code_upload.log 2>&1
gcloud dataproc clusters create "$cluster" --project="$project_id" --region="$region" \
  --zone=us-central1-a --image-version=2.2-debian12 --public-ip-address \
  --master-machine-type=n2-standard-4 --worker-machine-type=n2-standard-2 --num-workers=2 \
  --master-boot-disk-size=100GB --worker-boot-disk-size=50GB \
  --master-boot-disk-type=pd-balanced --worker-boot-disk-type=pd-standard \
  --bucket="${bucket#gs://}" --temp-bucket="${bucket#gs://}" \
  --max-age=60m --max-idle=15m --labels=purpose=ctr-final-benchmark \
  --properties="spark:spark.eventLog.enabled=true,spark:spark.eventLog.compress=false,spark:spark.eventLog.dir=$bucket/events" \
  > artifacts/cloud/cluster_create.log 2>&1
created=1
gcloud dataproc clusters describe "$cluster" --project="$project_id" --region="$region" --format=json > artifacts/cloud/cluster_created.json
printf 'Cluster created. Beginning complete-day ingestion.\n'

# Stop only this controller's earlier Cloud Shell ingress, avoiding two writers.
if [[ -f artifacts/cloud_shell_stage.pid ]]; then
  old_pid="$(cat artifacts/cloud_shell_stage.pid)"
  if [[ "$old_pid" =~ ^[0-9]+$ ]] && ps -p "$old_pid" -o args= | grep -q 'ctr.cloud_stage'; then
    kill "$old_pid" || true
  fi
fi
gcloud dataproc jobs submit pyspark "$code_prefix/cloud_stage_job.py" --project="$project_id" --region="$region" \
  --cluster="$cluster" --py-files="$code_prefix/ctr_code.zip" \
  --properties=spark.driver.memory=2g \
  -- --catalog="$code_prefix/source_catalog.json" --destination="$bucket/source" --day=2015-02-15 \
  > artifacts/cloud/ingest_job.log 2>&1
gcloud storage cp "$bucket/source/manifests/cloud_day_manifest.json" artifacts/cloud_day_manifest.json > artifacts/cloud/manifest_download.log 2>&1
printf 'Complete-day ingestion finished. Beginning distributed benchmark.\n'
gcloud storage cp artifacts/cloud_day_manifest.json "$code_prefix/cloud_day_manifest.json" > artifacts/cloud/manifest_upload.log 2>&1
gcloud dataproc jobs submit pyspark "$code_prefix/cloud_day_job.py" --project="$project_id" --region="$region" \
  --cluster="$cluster" --py-files="$code_prefix/ctr_code.zip" \
  --properties=spark.driver.memory=3g \
  -- --manifest="$code_prefix/cloud_day_manifest.json" --output="$bucket/benchmarks/day-2015-02-15" \
  > artifacts/cloud/benchmark_job.log 2>&1
printf 'Distributed benchmark finished. Preserving outputs.\n'
mkdir -p artifacts/cloud/day_summary
gcloud storage cp "$bucket/benchmarks/day-2015-02-15/summary/*.txt" artifacts/cloud/day_summary/ > artifacts/cloud/summary_download.log 2>&1
gcloud dataproc jobs list --project="$project_id" --region="$region" --cluster="$cluster" --format=json > artifacts/cloud/jobs.json
printf 'Benchmark complete; cluster cleanup follows.\n'
