"""Deploy the authorized private Cloud Run demo with a single static egress IP."""
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import read_json, write_json
from ctr.gcp import PROJECT, gcloud_binary, run_gcloud

REGION = "us-central1"
NAME = "ctr-final-demo"
SA = NAME + "@" + PROJECT + ".iam.gserviceaccount.com"
SECRET = "ctr-final-atlas-uri"
NETWORK = NAME + "-net"
SUBNET = NAME + "-subnet"
ROUTER = NAME + "-router"
ADDRESS = NAME + "-egress"


def run(arguments, value=None):
    result = subprocess.run([gcloud_binary(), "--project=" + PROJECT, *arguments],
                            input=value, capture_output=True, text=True, timeout=600)
    if result.returncode:
        # Secret values never enter command arguments or exception output.
        if value is not None:
            raise RuntimeError("Private secret upload failed")
        raise RuntimeError("Cloud command failed: " + result.stderr[-1800:])
    return result.stdout


def main():
    metadata = read_json("artifacts/full_cloud/final_app_build.json")
    build = run_gcloud(["builds", "describe", metadata["build"]["id"], "--region=" + REGION,
                       "--format=json"], json_result=True)
    if build["status"] != "SUCCESS":
        raise RuntimeError("Final app image is not ready: " + build["status"])
    digest = next(i["digest"] for i in build["results"]["images"] if i["name"] == metadata["image"])
    image = metadata["image"].rsplit(":", 1)[0] + "@" + digest
    run(["services", "enable", "secretmanager.googleapis.com", "compute.googleapis.com", "run.googleapis.com", "--quiet"])
    accounts = json.loads(run(["iam", "service-accounts", "list", "--format=json"]))
    if not any(a["email"] == SA for a in accounts):
        run(["iam", "service-accounts", "create", NAME, "--display-name=CTR final private demo", "--quiet"])
    secrets = json.loads(run(["secrets", "list", "--format=json"]))
    if not any(s["name"].endswith("/" + SECRET) for s in secrets):
        run(["secrets", "create", SECRET, "--replication-policy=automatic", "--quiet"])
    versions = json.loads(run(["secrets", "versions", "list", SECRET, "--format=json"]))
    if not any(v.get("state") == "ENABLED" for v in versions):
        uri = None
        for line in Path("../../A4/.private/atlas.env").read_text(encoding="utf-8-sig").splitlines():
            line = line.strip().removeprefix("export ")
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                if key.strip() in ("MDB_URI", "MONGODB_URI", "CTR_MONGODB_URI"):
                    uri = value.strip().strip('"').strip("'")
        if not uri:
            raise RuntimeError("Existing private Atlas configuration is missing")
        run(["secrets", "versions", "add", SECRET, "--data-file=-", "--quiet"], uri)
    run(["secrets", "add-iam-policy-binding", SECRET, "--member=serviceAccount:" + SA,
         "--role=roles/secretmanager.secretAccessor", "--quiet"])
    networks = json.loads(run(["compute", "networks", "list", "--format=json"]))
    if not any(n["name"] == NETWORK for n in networks):
        run(["compute", "networks", "create", NETWORK, "--subnet-mode=custom", "--quiet"])
    subnets = json.loads(run(["compute", "networks", "subnets", "list", "--regions=" + REGION, "--format=json"]))
    if not any(s["name"] == SUBNET for s in subnets):
        run(["compute", "networks", "subnets", "create", SUBNET, "--network=" + NETWORK,
             "--region=" + REGION, "--range=10.88.0.0/26", "--quiet"])
    addresses = json.loads(run(["compute", "addresses", "list", "--format=json"]))
    if not any(a["name"] == ADDRESS for a in addresses):
        run(["compute", "addresses", "create", ADDRESS, "--region=" + REGION, "--quiet"])
    routers = json.loads(run(["compute", "routers", "list", "--format=json"]))
    if not any(r["name"] == ROUTER for r in routers):
        run(["compute", "routers", "create", ROUTER, "--network=" + NETWORK, "--region=" + REGION, "--quiet"])
    router = json.loads(run(["compute", "routers", "describe", ROUTER, "--region=" + REGION, "--format=json"]))
    if not any(n["name"] == NAME + "-nat" for n in router.get("nats", [])):
        run(["compute", "routers", "nats", "create", NAME + "-nat", "--router=" + ROUTER,
             "--region=" + REGION, "--nat-custom-subnet-ip-ranges=" + SUBNET,
             "--nat-external-ip-pool=" + ADDRESS, "--quiet"])
    address = json.loads(run(["compute", "addresses", "describe", ADDRESS, "--region=" + REGION, "--format=json"]))
    write_json("artifacts/full_cloud/final_app_network.json", {"egress_ip": address["address"],
               "network": NETWORK, "subnet": SUBNET, "router": ROUTER, "region": REGION})
    print({"static_egress_ip": address["address"], "atlas_allowlist_pending": True}, flush=True)
    service = json.loads(run(["run", "deploy", NAME, "--region=" + REGION, "--image=" + image,
        "--service-account=" + SA, "--no-allow-unauthenticated", "--min-instances=0", "--max-instances=2",
        "--cpu=1", "--memory=1Gi", "--timeout=600", "--concurrency=20", "--port=8080",
        "--network=" + NETWORK, "--subnet=" + SUBNET, "--vpc-egress=all-traffic",
        "--set-secrets=CTR_MONGODB_URI=" + SECRET + ":latest", "--set-env-vars=CTR_MONGODB_DATABASE=ctr_final_full",
        "--labels=purpose=ctr-final-demo", "--format=json", "--quiet"]))
    proof = {"service": NAME, "url": service["status"]["url"], "region": REGION, "image": image,
             "service_identity": SA, "min_instances": 0, "max_instances": 2, "authentication_required": True,
             "secret_store": "Secret Manager", "static_egress_ip": address["address"],
             "atlas_cloud_query_verified": False}
    write_json("artifacts/full_cloud/final_app_deployment.json", proof)
    print(proof)


if __name__ == "__main__":
    main()
