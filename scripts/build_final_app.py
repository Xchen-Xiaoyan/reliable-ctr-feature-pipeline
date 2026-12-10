"""Build the private final demo image from an explicit public-material allowlist."""
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import write_json
from ctr.gcp import PROJECT, run_gcloud

paths = [Path("app.py"), Path("cloud_app/publish.py"), *Path("ctr").glob("*.py"), *Path("queries").glob("*")]
paths += [p for p in Path("artifacts/final_evidence").rglob("*") if p.is_file()]
paths = [p for p in paths if p.suffix in [".py", ".sql", ".json", ".csv", ".parquet"]]
fingerprint = hashlib.sha256()
fingerprint.update(Path("cloud_app/Dockerfile").read_bytes())
for p in sorted(paths):
    fingerprint.update(p.as_posix().encode() + p.read_bytes())
tag = fingerprint.hexdigest()[:16]
image = f"us-central1-docker.pkg.dev/{PROJECT}/ctr-final-controller/final-app:{tag}"
with tempfile.TemporaryDirectory(prefix="ctr-final-app-") as folder:
    stage = Path(folder)
    for p in paths:
        target = stage / p
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(p, target)
    shutil.copy2("cloud_app/Dockerfile", stage / "Dockerfile")
    build = run_gcloud(["builds", "submit", str(stage), "--region=us-central1", "--tag=" + image,
                       "--async", "--format=json", "--quiet"], json_result=True)
write_json("artifacts/full_cloud/final_app_build.json", {"image": image, "build": build,
           "source_files": [p.as_posix() for p in paths], "credentials_included": False})
print(json.dumps({"image": image, "build_id": build["id"], "source_files": len(paths)}))
