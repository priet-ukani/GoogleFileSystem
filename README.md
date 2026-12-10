# Google File System — Educational Distributed Storage

A Python implementation inspired by the original Google File System (GFS) paper. The project explores a metadata master, chunk servers, primary leases, synchronous replication, heartbeats, idempotent append requests, and repair of under-replicated chunks.

> Educational prototype, not a production filesystem or a complete reimplementation of Google's GFS. The master remains a single metadata authority; HTTP/JSON and SQLite keep the mechanics inspectable.

## Capabilities

- Fixed-size chunk storage (64 KiB by default).
- Separate metadata master and data-bearing chunk servers.
- Periodic chunk-server registration and heartbeats.
- Time-bounded primary leases with monotonically increasing epochs to reject stale primaries.
- Synchronous primary-to-replica writes before client acknowledgement.
- SQLite WAL persistence for metadata, chunk bytes, and operation IDs.
- Persistent append reservations and idempotency ledger for retry recognition.
- Failure detection and periodic replica repair by copying chunk snapshots and operation ledgers.
- Offset-based reads and writes across chunk boundaries.
- Health and cluster-status endpoints; environment-driven configuration.

## Architecture

```mermaid
flowchart TB
 C[Client] -->|metadata lookup| M[Master]
 C -->|read and write| P[Leased primary]
 M <-->|heartbeat and registration| S1[Chunk server 1]
 M <-->|heartbeat and registration| S2[Chunk server 2]
 P -->|synchronous replication| S2
 M --> DB[(SQLite metadata)]
 S1 --> D1[(Chunk store)]
 S2 --> D2[(Chunk store)]
 M -->|repair snapshot| S2
```

## Repository structure

```text
.
├── gfs/                 # installable implementation package
│   ├── settings.py      # environment-backed settings
│   ├── codec.py         # byte encoding and operation digest
│   ├── metadata.py      # namespace, placement, liveness, leases, append reservations
│   ├── chunk_store.py   # durable chunk bytes and idempotency ledger
│   ├── master.py        # metadata API and maintenance loop
│   ├── chunk_server.py  # storage API, heartbeats and replication
│   └── client.py        # client API and CLI
├── tests/               # unit and integration tests
├── docs/                # design notes
├── scripts/             # local cluster helpers
├── state/               # generated runtime state (ignored by git)
├── pyproject.toml
└── README.md
```

## Quick start

Requires Python 3.10+.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
python master_server.py
```

Start at least two chunk servers in separate terminals:

```bash
GFS_CHUNK_URL=http://127.0.0.1:50053 python chunk_server.py 50053 state/chunk-1
GFS_CHUNK_URL=http://127.0.0.1:50054 python chunk_server.py 50054 state/chunk-2
```

The default replication factor is two. For a one-server experiment, set GFS_REPLICATION_FACTOR=1.

```bash
python -c "from gfs.client import GFSClient; c=GFSClient(); c.create('/demo.txt'); c.write('/demo.txt', 'Hello distributed storage!'); print(c.read('/demo.txt'))"
```

## Configuration

| Variable | Default | Purpose |
|---|---:|---|
| GFS_MASTER_HOST | 127.0.0.1 | Master bind host |
| GFS_MASTER_PORT | 50052 | Master HTTP port |
| GFS_MASTER_URL | http://127.0.0.1:50052 | URL used by clients and chunk servers |
| GFS_METADATA_PATH | state/master.sqlite3 | Durable metadata database |
| GFS_HEARTBEAT_INTERVAL | 2 seconds | Heartbeat and maintenance interval |
| GFS_FAILURE_TIMEOUT | 8 seconds | Server failure-detection timeout |
| GFS_LEASE_SECONDS | 12 seconds | Primary lease duration |
| GFS_REPLICATION_FACTOR | 2 | Desired replica count |
| GFS_CHUNK_SIZE | 65536 bytes | Chunk size |
| GFS_REQUEST_TIMEOUT | 3 seconds | HTTP timeout |

## Checks

```bash
pytest -q
ruff check .
```

## Important consistency boundaries

- Writes synchronously replicate to all configured replicas. An unavailable replica fails the write rather than silently reducing durability.
- Append reservation currently accepts a single chunk-sized record. Larger records need a multi-chunk append protocol.
- A multi-chunk client write is not atomic as a whole; interruption can leave a written prefix.
- The master is a single point of coordination and is not replicated. There is no consensus-based master election.
- This is not POSIX-compatible and does not yet implement authentication, TLS policy, rack-aware placement, garbage collection, or checksums-on-read.
- The code is a learning prototype; feature claims should be treated as goals until corresponding end-to-end fault-injection tests pass.

## Reference

Inspired by *The Google File System*, Ghemawat, Gobioff, and Leung, SOSP 2003. Historical project report and presentation files are retained in the repository.
