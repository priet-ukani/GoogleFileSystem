from gfs.master import create_master_app
from gfs.metadata import MetadataStore
from gfs.settings import Settings


def test_health_and_file_endpoints(tmp_path):
    settings = Settings(
        master_host="127.0.0.1", master_port=50052,
        master_url="http://127.0.0.1:50052",
        metadata_path=str(tmp_path / "master.db"),
        heartbeat_interval=1, failure_timeout=4, lease_seconds=10,
        replication_factor=1, chunk_size=64, request_timeout=1,
    )
    store = MetadataStore(settings.metadata_path, 1, 10)
    app = create_master_app(settings, store)
    client = app.test_client()

    assert client.get("/health").json["status"] == "ok"
    assert client.post("/v1/files", json={"path": "/demo"}).status_code == 201
    assert client.post("/v1/files", json={"path": "/demo"}).status_code == 409
    assert client.get("/v1/files").json["files"] == ["/demo"]
    assert client.get("/v1/files/info", query_string={"path": "/demo"}).json["length"] == 0
