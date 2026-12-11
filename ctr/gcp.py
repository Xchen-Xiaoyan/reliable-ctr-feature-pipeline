"""Local Google Cloud access through the user's authorized official Cloud SDK.

Tokens stay in memory. No service-account keys or refresh tokens are copied into
the repository, VM, logs or command arguments.
"""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import threading

from google.auth.credentials import Credentials
from google.cloud import storage

PROJECT = "adsp32030-a1-510619"
ACCOUNT = os.environ.get("CTR_GCP_ACCOUNT", "")
BUCKET = "adsp32030-a1-510619-ctr-final"


def gcloud_binary():
    candidate = os.environ.get("CTR_GCLOUD_BIN") or shutil.which("gcloud")
    if candidate:
        return candidate
    candidate = Path.home() / ".local/share/ctr-tools/google-cloud-sdk/bin/gcloud"
    if not candidate.is_file():
        raise RuntimeError("Install the official Google Cloud CLI and log in to the configured account")
    return str(candidate)


def run_gcloud(arguments, *, json_result=False, timeout=300):
    account_args = ["--account=" + ACCOUNT] if ACCOUNT else []
    result = subprocess.run([gcloud_binary(), "--project=" + PROJECT, *account_args,
                             *arguments], capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError("Cloud SDK command failed: " + result.stderr[-3000:])
    return json.loads(result.stdout) if json_result else result.stdout


class GcloudCredentials(Credentials):
    """Refresh short-lived tokens via gcloud's existing private credential store."""
    def __init__(self):
        super().__init__()
        self._refresh_lock = threading.Lock()

    def refresh(self, request):
        with self._refresh_lock:
            account_args = ["--account=" + ACCOUNT] if ACCOUNT else []
            result = subprocess.run([gcloud_binary(), "auth", "print-access-token", *account_args,
                                     "--quiet"], capture_output=True, text=True, timeout=90)
            if result.returncode or not result.stdout.strip():
                raise RuntimeError("Cloud SDK token refresh failed; check the existing account login")
            self.token = result.stdout.strip()
            self.expiry = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=40)


def local_storage_client():
    if os.environ.get("CTR_USE_ADC") == "1":
        return storage.Client(project=PROJECT)
    credentials = GcloudCredentials()
    credentials.refresh(None)
    return storage.Client(project=PROJECT, credentials=credentials)


def create_full_cluster(name):
    """Eight vCPUs, bounded lifetime, dedicated purpose label, no billing upgrades."""
    if not name.startswith("ctr-full-"):
        raise ValueError("Full-source cluster must use its dedicated name prefix")
    return run_gcloud(["dataproc", "clusters", "create", name, "--region=us-central1",
        "--zone=us-central1-a", "--image-version=2.2-debian12", "--public-ip-address",
        "--master-machine-type=n2-highmem-2", "--worker-machine-type=n2-standard-2", "--num-workers=3",
        "--master-boot-disk-size=100GB", "--worker-boot-disk-size=50GB",
        "--master-boot-disk-type=pd-balanced", "--worker-boot-disk-type=pd-standard",
        "--bucket=" + BUCKET, "--temp-bucket=" + BUCKET, "--max-age=4h", "--max-idle=20m",
        "--labels=purpose=ctr-final-full",
        "--properties=spark:spark.eventLog.enabled=true,spark:spark.eventLog.compress=false,"
        "spark:spark.eventLog.dir=gs://" + BUCKET + "/events,"
        "spark:spark.executor.cores=1,spark:spark.executor.memory=2g,"
        "spark:spark.dynamicAllocation.maxExecutors=6", "--format=json"], json_result=True, timeout=900)
