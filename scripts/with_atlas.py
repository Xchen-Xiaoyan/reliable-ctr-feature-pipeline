"""Load an existing private env file without copying or printing its values.

Example: python scripts/with_atlas.py --env-file /private/atlas.env --module ctr.serving -- --publish
Only dedicated ctr_final_* collections are used by pipeline code.
"""
import argparse
import os
from pathlib import Path
import runpy
import sys

p = argparse.ArgumentParser()
p.add_argument("--env-file", required=True)
p.add_argument("--module", required=True, choices=["ctr.serving", "ctr.spark_jobs", "ctr.full_serving", "ctr.final_queries"])
p.add_argument("args", nargs=argparse.REMAINDER)
args = p.parse_args()
for line in Path(args.env_file).read_text(encoding="utf-8-sig").splitlines():
    line = line.strip().removeprefix("export ")
    if not line or line.startswith("#") or "=" not in line:
        continue
    key, value = line.split("=", 1)
    if key.strip() in ("MDB_URI", "MONGODB_URI", "CTR_MONGODB_URI"):
        os.environ.setdefault("CTR_MONGODB_URI", value.strip().strip('"').strip("'"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.argv = [args.module, *(args.args[1:] if args.args[:1] == ["--"] else args.args)]
try:
    runpy.run_module(args.module, run_name="__main__")
except Exception as exc:
    # Mongo errors can contain endpoint metadata; keep private configuration out of logs.
    from pymongo.errors import PyMongoError
    if isinstance(exc, PyMongoError):
        raise SystemExit(f"Atlas operation failed: {type(exc).__name__}; check private credentials/permissions/network") from None
    raise
