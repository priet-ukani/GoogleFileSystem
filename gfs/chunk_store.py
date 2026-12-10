import os
import sqlite3
import threading
import time
from pathlib import Path

from gfs.codec import digest_operation


class ChunkStore:
    """Durable chunk and idempotency store backed by SQLite WAL transactions."""

    def __init__(self, data_dir: str, chunk_size: int = 64 * 1024):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "chunks.sqlite3"
        self.chunk_size = chunk_size
        self._lock = threading.RLock()
        with self._connect() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS chunks(
                    handle TEXT PRIMARY KEY,
                    data BLOB NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS operations(
                    operation_id TEXT PRIMARY KEY,
                    handle TEXT NOT NULL,
                    digest TEXT NOT NULL,
                    result_offset INTEGER NOT NULL,
                    created_at REAL NOT NULL
                );
            """)

    def _connect(self):
        db = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
        db.execute("PRAGMA busy_timeout=10000")
        return db

    def create(self, handle: str):
        with self._lock, self._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO chunks(handle,data,version,updated_at) VALUES(?,?,1,?)",
                (handle, sqlite3.Binary(b""), time.time()),
            )

    def apply(self, handle: str, operation_id: str, kind: str, offset: int, payload: bytes):
        if not operation_id:
            raise ValueError("operation_id is required")
        if kind not in {"write", "append"}:
            raise ValueError("unsupported operation")
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if len(payload) > self.chunk_size or offset + len(payload) > self.chunk_size:
            raise ValueError("operation exceeds chunk boundary")
        digest = digest_operation(kind, offset, payload)

        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            previous = db.execute(
                "SELECT handle,digest,result_offset FROM operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
            if previous:
                if previous[0] != handle or previous[1] != digest:
                    db.rollback()
                    raise ValueError("operation_id was reused with different contents")
                db.commit()
                return {"offset": previous[2], "duplicate": True}

            row = db.execute("SELECT data,version FROM chunks WHERE handle=?", (handle,)).fetchone()
            if row is None:
                db.execute(
                    "INSERT INTO chunks(handle,data,version,updated_at) VALUES(?,?,1,?)",
                    (handle, sqlite3.Binary(b""), time.time()),
                )
                current, version = b"", 1
            else:
                current, version = bytes(row[0]), row[1]

            if kind == "append" and offset < len(current):
                db.rollback()
                raise ValueError("append offset is behind the durable chunk end")
            if kind == "write":
                new_data = bytearray(current)
                if offset > len(new_data):
                    new_data.extend(b"\x00" * (offset - len(new_data)))
                end = offset + len(payload)
                if end > len(new_data):
                    new_data.extend(b"\x00" * (end - len(new_data)))
                new_data[offset:end] = payload
            else:
                new_data = bytearray(current)
                if offset > len(new_data):
                    new_data.extend(b"\x00" * (offset - len(new_data)))
                new_data.extend(payload)

            db.execute(
                "UPDATE chunks SET data=?,version=?,updated_at=? WHERE handle=?",
                (sqlite3.Binary(bytes(new_data)), version + 1, time.time(), handle),
            )
            db.execute(
                "INSERT INTO operations(operation_id,handle,digest,result_offset,created_at) VALUES(?,?,?,?,?)",
                (operation_id, handle, digest, offset, time.time()),
            )
            db.commit()
            return {"offset": offset, "duplicate": False}

    def read(self, handle: str) -> bytes:
        with self._connect() as db:
            row = db.execute("SELECT data FROM chunks WHERE handle=?", (handle,)).fetchone()
        if row is None:
            raise FileNotFoundError(handle)
        return bytes(row[0])

    def snapshot(self, handle: str) -> dict:
        with self._connect() as db:
            row = db.execute(
                "SELECT data,version FROM chunks WHERE handle=?", (handle,)
            ).fetchone()
            if row is None:
                raise FileNotFoundError(handle)
            ops = db.execute(
                "SELECT operation_id,digest,result_offset FROM operations WHERE handle=?",
                (handle,),
            ).fetchall()
        import base64
        return {
            "handle": handle,
            "data": base64.b64encode(bytes(row[0])).decode("ascii"),
            "version": row[1],
            "operations": [
                {"operation_id": op[0], "digest": op[1], "offset": op[2]} for op in ops
            ],
        }

    def install_snapshot(self, snapshot: dict):
        import base64
        handle = snapshot["handle"]
        data = base64.b64decode(snapshot["data"], validate=True)
        if len(data) > self.chunk_size:
            raise ValueError("snapshot exceeds configured chunk size")
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "INSERT INTO chunks(handle,data,version,updated_at) VALUES(?,?,?,?) "
                "ON CONFLICT(handle) DO UPDATE SET data=excluded.data,version=excluded.version,updated_at=excluded.updated_at",
                (handle, sqlite3.Binary(data), int(snapshot["version"]), time.time()),
            )
            db.execute("DELETE FROM operations WHERE handle=?", (handle,))
            for op in snapshot.get("operations", []):
                db.execute(
                    "INSERT INTO operations(operation_id,handle,digest,result_offset,created_at) VALUES(?,?,?,?,?)",
                    (op["operation_id"], handle, op["digest"], int(op["offset"]), time.time()),
                )
            db.commit()

    def list_chunks(self):
        with self._connect() as db:
            return [row[0] for row in db.execute("SELECT handle FROM chunks ORDER BY handle")]
