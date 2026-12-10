import pytest

from gfs.metadata import MetadataStore


def register(store, server_id, port):
    store.register_server(server_id, f"http://127.0.0.1:{port}")
    store.heartbeat(server_id, [])


def test_file_namespace_and_path_validation(tmp_path):
    store = MetadataStore(str(tmp_path / "master.db"), replication_factor=2)
    assert store.create_file("/docs/readme.txt")
    assert not store.create_file("/docs/readme.txt")
    assert store.list_files() == ["/docs/readme.txt"]
    with pytest.raises(ValueError):
        store.create_file("../../etc/passwd")


def test_replica_allocation_and_lease_epoch(tmp_path):
    store = MetadataStore(str(tmp_path / "master.db"), replication_factor=2, lease_seconds=30)
    register(store, "node-a", 6101)
    register(store, "node-b", 6102)
    store.create_file("/data")
    handle, replicas, allocated = store.locate_or_allocate("/data", 0)
    assert allocated
    assert len(replicas) == 2

    lease = store.get_lease(handle)
    assert store.validate_lease(handle, lease["primary_id"], lease["epoch"])
    assert not store.validate_lease(handle, "not-primary", lease["epoch"])


def test_append_reservation_is_idempotent_and_serialized(tmp_path):
    store = MetadataStore(str(tmp_path / "master.db"), replication_factor=1)
    store.create_file("/events")
    first = store.reserve_append("/events", "request-1", 3, "digest-1", 8)
    retry = store.reserve_append("/events", "request-1", 3, "digest-1", 8)
    second = store.reserve_append("/events", "request-2", 2, "digest-2", 8)
    assert first["offset"] == retry["offset"] == 0
    assert second["offset"] == 3
    assert store.complete_append("/events", "request-1")
    assert store.file_info("/events")["length"] == 3
    assert store.complete_append("/events", "request-2")
    assert store.file_info("/events")["length"] == 5
