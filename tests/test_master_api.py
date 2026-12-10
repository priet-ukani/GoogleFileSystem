from io import BytesIO

from gfs.master import create_master_app
from gfs.metadata import MetadataStore
from gfs.settings import Settings


def make_app(tmp_path):
    settings = Settings(
        master_host="127.0.0.1", master_port=50052,
        master_url="http://127.0.0.1:50052",
        metadata_path=str(tmp_path / "master.db"),
        heartbeat_interval=1, failure_timeout=4, lease_seconds=10,
        replication_factor=1, chunk_size=64, request_timeout=1,
    )
    store = MetadataStore(settings.metadata_path, 1, 10)
    return create_master_app(settings, store)


def test_health_and_file_endpoints(tmp_path):
    app = make_app(tmp_path)
    client = app.test_client()

    assert client.get("/health").json["status"] == "ok"
    assert client.post("/v1/files", json={"path": "/demo"}).status_code == 201
    assert client.post("/v1/files", json={"path": "/demo"}).status_code == 409
    assert client.get("/v1/files").json["files"] == ["/demo"]
    assert client.get("/v1/files/info", query_string={"path": "/demo"}).json["length"] == 0


def test_dashboard_assets_are_served(tmp_path):
    client = make_app(tmp_path).test_client()

    page = client.get("/")
    stylesheet = client.get("/ui/styles.css")
    script = client.get("/ui/app.js")

    assert page.status_code == 200
    assert b"Storage overview" in page.data
    assert stylesheet.status_code == 200
    assert b".stats-grid" in stylesheet.data
    assert script.status_code == 200
    assert b"refreshDashboard" in script.data


def test_dashboard_upload_and_download(tmp_path):
    app = make_app(tmp_path)
    client = app.test_client()
    stored = {}

    class FakeGFSClient:
        def create(self, path):
            if path in stored:
                return False
            stored[path] = b""
            return True

        def write(self, path, payload):
            stored[path] = payload

        def get_file_info(self, path):
            if path not in stored:
                raise FileNotFoundError(path)
            return {"path": path, "length": len(stored[path])}

        def read(self, path):
            return stored[path]

    app.config["GFS_CLIENT_FACTORY"] = FakeGFSClient

    uploaded = client.post(
        "/v1/files/upload",
        data={"path": "/docs/hello.txt", "file": (BytesIO(b"hello gfs"), "hello.txt")},
        content_type="multipart/form-data",
    )
    assert uploaded.status_code == 201
    assert uploaded.json["length"] == 9

    downloaded = client.get("/v1/files/download?path=%2Fdocs%2Fhello.txt")
    assert downloaded.status_code == 200
    assert downloaded.data == b"hello gfs"

    duplicate = client.post(
        "/v1/files/upload",
        data={"path": "/docs/hello.txt", "file": (BytesIO(b"again"), "hello.txt")},
        content_type="multipart/form-data",
    )
    assert duplicate.status_code == 409
