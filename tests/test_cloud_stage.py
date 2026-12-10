import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("google.cloud.storage")


def test_ingress_uses_checksum_supported_by_older_image_sdk(tmp_path, monkeypatch):
    from ctr import cloud_stage
    from ctr.common import read_json

    parquet = tmp_path / "fixture.parquet"
    pq.write_table(pa.table({"label": [0, 1, 0]}), parquet)
    payload = parquet.read_bytes()
    uploaded = []

    class Blob:
        def __init__(self, name, chunk_size=None):
            self.name = name
            self.metadata = None
        def upload_from_filename(self, filename, if_generation_match, checksum, timeout):
            # Contract of the older SDK preinstalled in the actual cloud image.
            if checksum not in ("md5", "crc32c", None):
                raise ValueError("unsupported transfer checksum")
            assert checksum == "md5"
            assert if_generation_match == 0
            assert open(filename, "rb").read() == payload
            uploaded.append(self.metadata)
        def upload_from_string(self, body, content_type):
            assert json.loads(body)["rows"] == 3

    class Bucket:
        name = "fixture-bucket"
        def get_blob(self, name):
            return None
        def blob(self, name, chunk_size=None):
            return Blob(name, chunk_size)

    class Client:
        def bucket(self, name):
            return Bucket()

    class Response:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def raise_for_status(self):
            pass
        def iter_content(self, chunk_size):
            yield payload

    monkeypatch.setattr(cloud_stage.storage, "Client", Client)
    calls = []
    def flaky_get(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise cloud_stage.requests.exceptions.ConnectionError("simulated connection reset")
        return Response()
    monkeypatch.setattr(cloud_stage.requests, "get", flaky_get)
    monkeypatch.setattr(cloud_stage.time, "sleep", lambda seconds: None)
    catalog = {"revision": "fixture", "files": [{"path": "data/day=2015-02-15/fixture.parquet",
        "day": "2015-02-15", "size_bytes": len(payload), "lfs_sha256": hashlib.sha256(payload).hexdigest()}]}
    output = tmp_path / "manifest.json"
    cloud_stage.stage(catalog, "gs://fixture-bucket/test", ["2015-02-15"], 1_000_000, 1, output)
    result = read_json(output)
    assert result["rows"] == 3
    assert uploaded[0]["sha256"] == hashlib.sha256(payload).hexdigest()
    assert len(calls) == 2 and result["files"][0]["transfer_attempts"] == 2
