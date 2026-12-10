from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    master_host: str = os.getenv("GFS_MASTER_HOST", "127.0.0.1")
    master_port: int = int(os.getenv("GFS_MASTER_PORT", "50052"))
    master_url: str = os.getenv("GFS_MASTER_URL", "http://127.0.0.1:50052")
    metadata_path: str = os.getenv("GFS_METADATA_PATH", "state/master.sqlite3")
    heartbeat_interval: float = float(os.getenv("GFS_HEARTBEAT_INTERVAL", "2"))
    failure_timeout: float = float(os.getenv("GFS_FAILURE_TIMEOUT", "8"))
    lease_seconds: float = float(os.getenv("GFS_LEASE_SECONDS", "12"))
    replication_factor: int = int(os.getenv("GFS_REPLICATION_FACTOR", "2"))
    chunk_size: int = int(os.getenv("GFS_CHUNK_SIZE", str(64 * 1024)))
    request_timeout: float = float(os.getenv("GFS_REQUEST_TIMEOUT", "3"))

    @classmethod
    def from_env(cls):
        return cls()
