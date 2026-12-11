#!/usr/bin/env bash
# Read-only inspection; no resource creation or billing-account upgrade.
set -euo pipefail
project_id="${CTR_GCP_PROJECT:-adsp32030-a1-510619}"
region="${CTR_GCP_REGION:-us-central1}"
mkdir -p artifacts/cloud
gcloud projects describe "$project_id" --format=json > artifacts/cloud/project.json
gcloud dataproc clusters list --project="$project_id" --region="$region" --format=json > artifacts/cloud/clusters.json
gcloud storage buckets list --project="$project_id" --format=json > artifacts/cloud/buckets.json
gcloud compute regions describe "$region" --project="$project_id" --format='json(quotas)' > artifacts/cloud/region_quotas.json
gcloud services list --enabled --project="$project_id" --format='value(config.name)' > artifacts/cloud/enabled_services.txt
printf 'Preflight saved under artifacts/cloud. Review resource limits and budget in Cloud Console before resource creation.\n'
