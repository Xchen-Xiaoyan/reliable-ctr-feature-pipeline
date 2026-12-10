"""Build a private, credential-free controller image from an explicit file allowlist."""
import hashlib
from pathlib import Path
import shutil
import sys
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.gcp import PROJECT, run_gcloud
from ctr.common import write_json

Path(".private").mkdir(exist_ok=True)
destination = Path(tempfile.mkdtemp(prefix="cloud-controller-build-", dir=".private"))
paths = [*Path("ctr").glob("*.py"), *Path("scripts").glob("*.py"), *Path("queries").glob("*.sql"),
    Path("artifacts/source_catalog.json"), Path("artifacts/source_summary.json"), Path("artifacts/cloud/day_summary.json")]
for source in paths:
    target = destination / source
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
for name in ("Dockerfile", "controller-requirements.txt"):
    shutil.copyfile(Path("cloud_controller") / name, destination / name)
# No env files, SDK credential stores, A4 files, course documents or raw data.
expected = {p.as_posix() for p in paths} | {"Dockerfile", "controller-requirements.txt"}
actual = {p.relative_to(destination).as_posix() for p in destination.rglob("*") if p.is_file()}
if actual != expected:
    raise ValueError("Isolated build context contains unexpected files; choose a fresh context directory")
digest = hashlib.sha256()
for file in sorted(actual):
    digest.update(file.encode())
    digest.update((destination / file).read_bytes())
build_id = digest.hexdigest()[:16]
repo = "ctr-final-controller"
repos = run_gcloud(["artifacts", "repositories", "list", "--location=us-central1", "--format=json"], json_result=True)
if not any(r["name"].endswith("/" + repo) for r in repos):
    run_gcloud(["artifacts", "repositories", "create", repo, "--location=us-central1", "--repository-format=docker",
        "--description=Private bounded CTR project controller", "--quiet"], timeout=300)
image = f"us-central1-docker.pkg.dev/{PROJECT}/{repo}/orchestrator:{build_id}"
build = run_gcloud(["builds", "submit", str(destination), "--tag=" + image, "--region=us-central1", "--async", "--format=json"], json_result=True, timeout=300)
write_json("artifacts/full_cloud/controller_build.json", {"image": image, "build_id": build_id,
    "source_files": sorted(actual), "build": build})
print({"image": image, "cloud_build_id": build["id"], "file_count": len(actual), "credential_files": 0}, flush=True)
