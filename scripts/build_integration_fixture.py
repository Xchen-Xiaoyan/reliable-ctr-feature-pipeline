"""Small real-data prefix for testing the direct streaming-to-Atlas callback."""
import hashlib
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import read_json, write_json

source = read_json("artifacts/dev_manifest.json")
files = []
for entry in source["files"][:2]:
    first = next(pq.ParquetFile(entry["local_path"]).iter_batches(batch_size=500))
    path = Path("data/integration") / f"day={entry['day']}" / "fixture.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_batches([first]), path)
    files.append({"path": path.as_posix(), "local_path": path.as_posix(), "day": entry["day"],
                  "source_file": entry["path"], "size_bytes": path.stat().st_size,
                  "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "rows": first.num_rows})
write_json("artifacts/integration_manifest.json", {"repo_id": source["repo_id"], "revision": source["revision"],
    "scope": "integration_fixture_only", "days": [f["day"] for f in files], "rows": sum(f["rows"] for f in files),
    "compressed_input_bytes": sum(f["size_bytes"] for f in files), "files": files})
print("Built 1,000-row real-data fixture; not additional full-data processing evidence")
