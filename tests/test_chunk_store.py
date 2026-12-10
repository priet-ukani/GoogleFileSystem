import pytest

from gfs.chunk_store import ChunkStore


def test_write_read_and_durable_idempotency(tmp_path):
    store = ChunkStore(str(tmp_path), chunk_size=32)
    store.create("chunk-a")
    result = store.apply("chunk-a", "op-1", "write", 0, b"hello")
    assert result == {"offset": 0, "duplicate": False}
    assert store.read("chunk-a") == b"hello"

    restarted = ChunkStore(str(tmp_path), chunk_size=32)
    duplicate = restarted.apply("chunk-a", "op-1", "write", 0, b"hello")
    assert duplicate["duplicate"] is True
    assert restarted.read("chunk-a") == b"hello"


def test_operation_id_cannot_be_reused_with_different_payload(tmp_path):
    store = ChunkStore(str(tmp_path), chunk_size=32)
    store.create("chunk-a")
    store.apply("chunk-a", "same-id", "write", 0, b"first")
    with pytest.raises(ValueError, match="reused"):
        store.apply("chunk-a", "same-id", "write", 0, b"other")


def test_append_rejects_overlap_and_chunk_overflow(tmp_path):
    store = ChunkStore(str(tmp_path), chunk_size=8)
    store.create("chunk-a")
    store.apply("chunk-a", "append-1", "append", 0, b"1234")
    with pytest.raises(ValueError, match="behind"):
        store.apply("chunk-a", "append-2", "append", 2, b"x")
    with pytest.raises(ValueError, match="chunk boundary"):
        store.apply("chunk-a", "append-3", "append", 7, b"xx")


def test_snapshot_restores_bytes_and_operation_ledger(tmp_path):
    source = ChunkStore(str(tmp_path / "source"), chunk_size=32)
    source.create("chunk-a")
    source.apply("chunk-a", "append-1", "append", 0, b"hello")
    snapshot = source.snapshot("chunk-a")

    target = ChunkStore(str(tmp_path / "target"), chunk_size=32)
    target.install_snapshot(snapshot)
    assert target.read("chunk-a") == b"hello"
    assert target.apply("chunk-a", "append-1", "append", 0, b"hello")["duplicate"]
