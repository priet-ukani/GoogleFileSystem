"""Legacy constants mapped to environment-driven GFS settings."""
from gfs.settings import Settings

_settings = Settings.from_env()
MASTER_HOST = _settings.master_host
MASTER_PORT = _settings.master_port
METADATA_STORE = _settings.metadata_path
OPERATION_LOG = "state/operations.log"
LEASE_TIME_SECONDS = _settings.lease_seconds
HEARTBEAT_INTERVAL_SECONDS = _settings.heartbeat_interval
REPLICATION_FACTOR = _settings.replication_factor
CHUNK_SIZE_BYTES = _settings.chunk_size
CLIENT_CHUNK_CACHE_TTL_SECONDS = 60
