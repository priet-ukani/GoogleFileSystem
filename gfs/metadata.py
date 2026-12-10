import sqlite3
import threading
import time
import uuid
from pathlib import Path


class MetadataStore:
    """SQLite-backed metadata for namespace, chunk placement, liveness and leases."""

    def __init__(self, db_path: str, replication_factor: int = 2, lease_seconds: float = 12):
        if replication_factor < 1:
            raise ValueError("replication_factor must be at least one")
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.replication_factor = replication_factor
        self.lease_seconds = lease_seconds
        self._lock = threading.RLock()
        with self._connect() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS servers(
                    server_id TEXT PRIMARY KEY, url TEXT NOT NULL,
                    last_seen REAL NOT NULL, active INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS files(
                    path TEXT PRIMARY KEY, length INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS chunks(
                    handle TEXT PRIMARY KEY, path TEXT NOT NULL, chunk_index INTEGER NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1, UNIQUE(path,chunk_index)
                );
                CREATE TABLE IF NOT EXISTS replicas(
                    handle TEXT NOT NULL, server_id TEXT NOT NULL,
                    PRIMARY KEY(handle,server_id)
                );
                CREATE TABLE IF NOT EXISTS leases(
                    handle TEXT PRIMARY KEY, primary_id TEXT NOT NULL,
                    epoch INTEGER NOT NULL, expires_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS append_reservations(
                    path TEXT NOT NULL, request_id TEXT NOT NULL, offset INTEGER NOT NULL,
                    size INTEGER NOT NULL, digest TEXT NOT NULL, status TEXT NOT NULL,
                    PRIMARY KEY(path,request_id)
                );
            """)

    def _connect(self):
        db = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=10000")
        return db

    @staticmethod
    def validate_path(path: str) -> str:
        if not isinstance(path, str) or not path.strip():
            raise ValueError("file path is required")
        normalized = "/" + path.strip().lstrip("/")
        if ".." in Path(normalized).parts:
            raise ValueError("parent traversal is not allowed")
        return normalized

    def register_server(self, server_id: str, url: str):
        if not server_id or not url.startswith(("http://", "https://")):
            raise ValueError("server_id and an HTTP(S) URL are required")
        with self._lock, self._connect() as db:
            db.execute(
                "INSERT INTO servers(server_id,url,last_seen,active) VALUES(?,?,?,1) "
                "ON CONFLICT(server_id) DO UPDATE SET url=excluded.url,last_seen=excluded.last_seen,active=1",
                (server_id, url.rstrip("/"), time.time()),
            )

    def heartbeat(self, server_id: str, chunks: list[str]):
        with self._lock, self._connect() as db:
            cur = db.execute(
                "UPDATE servers SET last_seen=?,active=1 WHERE server_id=?",
                (time.time(), server_id),
            )
            if cur.rowcount == 0:
                return False
            for handle in chunks:
                if db.execute("SELECT 1 FROM chunks WHERE handle=?", (handle,)).fetchone():
                    db.execute(
                        "INSERT OR IGNORE INTO replicas(handle,server_id) VALUES(?,?)",
                        (handle, server_id),
                    )
            return True

    def expire_servers(self, failure_timeout: float):
        with self._lock, self._connect() as db:
            cur = db.execute(
                "UPDATE servers SET active=0 WHERE active=1 AND last_seen<?",
                (time.time() - failure_timeout,),
            )
            return cur.rowcount

    def live_servers(self):
        with self._connect() as db:
            rows = db.execute(
                "SELECT server_id,url,last_seen FROM servers WHERE active=1 ORDER BY server_id"
            ).fetchall()
        return [dict(row) for row in rows]

    def create_file(self, path: str):
        path = self.validate_path(path)
        with self._lock, self._connect() as db:
            try:
                db.execute(
                    "INSERT INTO files(path,length,created_at) VALUES(?,0,?)",
                    (path, time.time()),
                )
                return True
            except sqlite3.IntegrityError:
                return False

    def list_files(self, prefix: str = "/"):
        prefix = self.validate_path(prefix) if prefix != "/" else "/"
        with self._connect() as db:
            if prefix == "/":
                rows = db.execute("SELECT path FROM files ORDER BY path").fetchall()
            else:
                rows = db.execute(
                    "SELECT path FROM files WHERE substr(path,1,?)=? ORDER BY path",
                    (len(prefix), prefix),
                ).fetchall()
        return [row["path"] for row in rows]

    def file_info(self, path: str):
        path = self.validate_path(path)
        with self._connect() as db:
            row = db.execute("SELECT path,length FROM files WHERE path=?", (path,)).fetchone()
        return dict(row) if row else None

    def set_file_length(self, path: str, length: int):
        if length < 0:
            raise ValueError("length must be non-negative")
        path = self.validate_path(path)
        with self._lock, self._connect() as db:
            cur = db.execute(
                "UPDATE files SET length=MAX(length,?) WHERE path=?", (length, path)
            )
            return cur.rowcount > 0

    def locate_or_allocate(self, path: str, index: int):
        path = self.validate_path(path)
        if index < 0:
            raise ValueError("chunk index must be non-negative")
        with self._lock, self._connect() as db:
            if not db.execute("SELECT 1 FROM files WHERE path=?", (path,)).fetchone():
                raise FileNotFoundError(path)
            row = db.execute(
                "SELECT handle FROM chunks WHERE path=? AND chunk_index=?", (path, index)
            ).fetchone()
            if row:
                handle = row["handle"]
                replicas = db.execute(
                    "SELECT s.server_id,s.url FROM replicas r JOIN servers s USING(server_id) "
                    "WHERE r.handle=? AND s.active=1 ORDER BY s.server_id", (handle,)
                ).fetchall()
                return handle, [dict(r) for r in replicas], False

            servers = db.execute(
                "SELECT server_id,url FROM servers WHERE active=1 ORDER BY "
                "(SELECT COUNT(*) FROM replicas WHERE replicas.server_id=servers.server_id),server_id"
            ).fetchall()
            if len(servers) < self.replication_factor:
                raise RuntimeError(
                    f"need {self.replication_factor} live chunk servers; found {len(servers)}"
                )
            selected = [dict(row) for row in servers[:self.replication_factor]]
            handle = uuid.uuid4().hex
            db.execute(
                "INSERT INTO chunks(handle,path,chunk_index,version) VALUES(?,?,?,1)",
                (handle, path, index),
            )
            db.executemany(
                "INSERT INTO replicas(handle,server_id) VALUES(?,?)",
                [(handle, server["server_id"]) for server in selected],
            )
            return handle, selected, True

    def get_lease(self, handle: str):
        now = time.time()
        with self._lock, self._connect() as db:
            row = db.execute(
                "SELECT l.primary_id,l.epoch,l.expires_at,s.url,s.active "
                "FROM leases l LEFT JOIN servers s ON s.server_id=l.primary_id WHERE l.handle=?",
                (handle,),
            ).fetchone()
            if row and row["active"] and row["expires_at"] > now:
                return {
                    "primary_id": row["primary_id"], "primary_url": row["url"],
                    "epoch": row["epoch"], "expires_at": row["expires_at"],
                }
            replicas = db.execute(
                "SELECT s.server_id,s.url FROM replicas r JOIN servers s USING(server_id) "
                "WHERE r.handle=? AND s.active=1 ORDER BY s.server_id", (handle,)
            ).fetchall()
            if not replicas:
                raise RuntimeError("chunk has no live replicas")
            epoch = row["epoch"] + 1 if row else 1
            primary = replicas[0]
            expires = now + self.lease_seconds
            db.execute(
                "INSERT INTO leases(handle,primary_id,epoch,expires_at) VALUES(?,?,?,?) "
                "ON CONFLICT(handle) DO UPDATE SET primary_id=excluded.primary_id,"
                "epoch=excluded.epoch,expires_at=excluded.expires_at",
                (handle, primary["server_id"], epoch, expires),
            )
            return {
                "primary_id": primary["server_id"], "primary_url": primary["url"],
                "epoch": epoch, "expires_at": expires,
            }

    def validate_lease(self, handle: str, primary_id: str, epoch: int):
        with self._connect() as db:
            row = db.execute("SELECT * FROM leases WHERE handle=?", (handle,)).fetchone()
        return bool(
            row and row["primary_id"] == primary_id and row["epoch"] == epoch
            and row["expires_at"] > time.time()
        )

    def add_replica(self, handle: str, server_id: str):
        with self._lock, self._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO replicas(handle,server_id) VALUES(?,?)",
                (handle, server_id),
            )

    def under_replicated_chunks(self):
        with self._connect() as db:
            handles = db.execute("SELECT handle FROM chunks ORDER BY handle").fetchall()
            result = []
            for row in handles:
                handle = row["handle"]
                replicas = db.execute(
                    "SELECT s.server_id,s.url FROM replicas r JOIN servers s USING(server_id) "
                    "WHERE r.handle=? AND s.active=1 ORDER BY s.server_id", (handle,)
                ).fetchall()
                if len(replicas) < self.replication_factor:
                    targets = db.execute(
                        "SELECT server_id,url FROM servers WHERE active=1 "
                        "AND server_id NOT IN (SELECT server_id FROM replicas WHERE handle=?) "
                        "ORDER BY server_id", (handle,)
                    ).fetchall()
                    if replicas and targets:
                        result.append({
                            "handle": handle, "source": dict(replicas[0]),
                            "target": dict(targets[0]),
                        })
        return result

    def reserve_append(self, path: str, request_id: str, size: int, digest: str, chunk_size: int):
        path = self.validate_path(path)
        if not request_id or size <= 0 or size > chunk_size:
            raise ValueError("append requires a request_id and 1..chunk_size bytes")
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            file_row = db.execute("SELECT length FROM files WHERE path=?", (path,)).fetchone()
            if not file_row:
                db.rollback()
                raise FileNotFoundError(path)
            existing = db.execute(
                "SELECT offset,size,digest,status FROM append_reservations WHERE path=? AND request_id=?",
                (path, request_id),
            ).fetchone()
            if existing:
                if existing["size"] != size or existing["digest"] != digest:
                    db.rollback()
                    raise ValueError("request_id reused with different append data")
                db.commit()
                return {"offset": existing["offset"], "status": existing["status"]}

            pending = db.execute(
                "SELECT COALESCE(MAX(offset+size),?) AS end FROM append_reservations WHERE path=?",
                (file_row["length"], path),
            ).fetchone()["end"]
            offset = max(file_row["length"], pending)
            if offset % chunk_size + size > chunk_size:
                offset += chunk_size - (offset % chunk_size)
            db.execute(
                "INSERT INTO append_reservations(path,request_id,offset,size,digest,status) "
                "VALUES(?,?,?,?,?,'pending')",
                (path, request_id, offset, size, digest),
            )
            db.commit()
            return {"offset": offset, "status": "pending"}

    def complete_append(self, path: str, request_id: str):
        path = self.validate_path(path)
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            cur = db.execute(
                "UPDATE append_reservations SET status='committed' WHERE path=? AND request_id=?",
                (path, request_id),
            )
            if cur.rowcount == 0:
                db.rollback()
                return False
            length = db.execute("SELECT length FROM files WHERE path=?", (path,)).fetchone()["length"]
            rows = db.execute(
                "SELECT offset,size,status FROM append_reservations "
                "WHERE path=? AND offset>=? ORDER BY offset", (path, length)
            ).fetchall()
            for row in rows:
                if row["status"] != "committed":
                    break
                if row["offset"] < length:
                    continue
                length = row["offset"] + row["size"]
            db.execute("UPDATE files SET length=? WHERE path=?", (length, path))
            db.commit()
            return True
