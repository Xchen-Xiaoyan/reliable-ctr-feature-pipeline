"""Dataproc driver-side ingress when Cloud Shell download throughput is insufficient."""
import argparse
import importlib.util
import json
import subprocess
import sys

from urllib.parse import urlparse

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
p.add_argument("--destination", required=True)
p.add_argument("--day", required=True)
args = p.parse_args()
try:
    import google.cloud.storage
    import pyarrow.parquet
    import requests
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "--user", "google-cloud-storage", "pyarrow", "requests"])
from ctr.cloud_stage import stage
from google.cloud import storage
print({"google_cloud_storage_version": storage.__version__, "ingress_threads": 8,
       "upload_chunk_mib": 8, "transfer_checksum": "md5", "source_checksum": "sha256"}, flush=True)

# Ingress is a bounded driver task; no Spark context/executors are needed here.
# The distributed benchmark is submitted as a separate analytical application.
uri = urlparse(args.catalog)
if uri.scheme != "gs":
    raise ValueError("Catalog must be a GCS URI")
catalog = json.loads(storage.Client().bucket(uri.netloc).blob(uri.path.lstrip("/")).download_as_text())
stage(catalog, args.destination, [args.day], 13_000_000_000, 8, "cloud_day_manifest.json")
