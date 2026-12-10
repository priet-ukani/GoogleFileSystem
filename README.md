# Google File System — Distributed Storage Simulator

<p align="center">
  <strong>A hands-on distributed file-system inspired by the Google File System (GFS)</strong><br/>
  Heartbeats · Lease-based primaries · Replication · Durable append IDs · Failure detection · Re-replication
</p>

<p align="center">
  <img alt="Python" src="https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white"/>
  <img alt="Flask" src="https://img.shields.io/badge/API-Flask-black?logo=flask"/>
  <img alt="Storage" src="https://img.shields.io/badge/Metadata-SQLite%20WAL-003B57?logo=sqlite"/>
  <img alt="Tests" src="https://img.shields.io/badge/Tests-pytest-0A9EDC?logo=pytest"/>
</p>

## Overview

An educational, multi-process storage system exploring GFS concepts: a metadata master, replicated chunk servers, client-side chunk routing, primary leases, periodic heartbeats, and recovery after node failure.

The implementation is intentionally small enough to study while exposing real distributed-systems concerns: durable operation IDs, stale lease rejection, partial replication failure, metadata persistence, and replica repair.

> **Scope:** this is a learning project, not a production filesystem. The master is a single metadata authority; HTTP is used for node-to-node communication; security, consensus, large-scale streaming, and production-grade consistency guarantees are outside the current scope. See [Design and limitations](docs/DESIGN.md).

## Web console

The master exposes a lightweight browser dashboard at **http://localhost:50052/**. It is designed for local development and demonstrations, and provides:

- A live cluster summary: active storage nodes, file count, under-replicated chunks, and configured replication factor.
- A namespace browser with file sizes, path filtering, and download actions.
- File creation and browser-based uploads (up to 16 MB per request).
- Storage-node heartbeat and endpoint visibility, refreshed automatically.
- Responsive layouts for desktop and mobile screens.

Start the cluster with Docker Compose:

~~~bash
docker compose up --build
~~~

Then open [http://localhost:50052](http://localhost:50052). You can also start the master and chunk servers using the individual commands documented below.

The dashboard talks to the master's HTTP API. Browser uploads are written through the same GFS client path as CLI writes, so data is chunked and sent through the active primary/replica flow. Downloads use the normal client read path and replica fallback.

> **Security note:** the demo API and dashboard do not implement user authentication, authorization, TLS termination, or per-user quotas. Run this stack on a trusted local/development network only; do not expose its ports to the public internet.

## Architecture

~~~mermaid
flowchart TB
    C["GFS Client"] -->|"namespace / locate / append reservation"| M["Master"]
    C -->|"write to leased primary"| P["Primary Chunk Server"]
    M <-->|"heartbeat + chunk inventory"| P
    M <-->|"heartbeat + chunk inventory"| S["Secondary Chunk Server"]
    M <-->|"heartbeat + chunk inventory"| R["Additional Chunk Server"]
    P -->|"synchronous replica apply"| S
    P -->|"synchronous replica apply"| R
    M -->|"lease validation"| P
    M -->|"repair / snapshot copy"| R
    M[("SQLite metadata + leases + append reservations")]
    P[("SQLite WAL chunk + operation ledger")]
    S[("SQLite WAL chunk + operation ledger")]
    R[("SQLite WAL chunk + operation ledger")]
~~~

## Capabilities

- **Heartbeat and failure detection:** chunk servers register and periodically report their chunk inventory. The master marks servers unavailable after a configurable timeout.
- **Primary leases:** each chunk has a primary with an expiring lease and monotonically increasing epoch. Writes validate the current lease before mutation.
- **Replication:** writes are synchronously forwarded to the listed replicas before the primary acknowledges them.
- **Durable operation IDs:** the operation ID and payload digest are committed in the same SQLite transaction as the data mutation. Identical retries are idempotent; reusing an ID with different contents is rejected.
- **Append reservations:** the master allocates append offsets transactionally and makes retries with the same request ID return the original reservation.
- **Replica repair:** the master scans for chunks below the configured replication factor and copies a snapshot—including the operation ledger—to a healthy node.
- **Read fallback:** the client tries the leased primary and then other available replicas.
- **Chunk-aware I/O:** client reads and writes split payloads across chunk boundaries and support byte offsets.
- **Persistent identity:** chunk servers keep a stable ID in their data directory so they can re-register after restart.

## Repository layout

~~~text
.
├── gfs/
│   ├── chunk_server.py    # Chunk-server HTTP API and heartbeat loop
│   ├── chunk_store.py     # Durable chunk data + idempotency ledger
│   ├── client.py          # Client API and interactive CLI
│   ├── codec.py           # Wire encoding and operation digests
│   ├── master.py          # Master API, maintenance, and repair
│   ├── metadata.py        # SQLite metadata and lease/append logic
│   └── settings.py        # Environment-driven configuration
├── tests/                 # Storage, metadata, and API tests
├── docs/
│   └── DESIGN.md          # Protocol notes, trade-offs, limitations
├── .github/workflows/     # CI
├── docker-compose.yml     # Master + three chunk servers
├── Dockerfile
├── pyproject.toml
└── README.md
~~~

Legacy root-level scripts are retained as thin compatibility entry points. Runtime databases, logs, and chunk data belong in local state directories and are ignored by Git.

## Quick start

### Docker Compose

Requires Docker Engine and the Compose plugin.

~~~bash
docker compose up --build -d
docker compose ps
curl http://localhost:50052/health
~~~

The topology starts one master and three chunk servers. The default replication factor is two.

Run the client from a local Python environment:

~~~bash
GFS_MASTER_URL=http://localhost:50052 python -m gfs.client
~~~

### Local Python processes

Requires Python 3.10+.

~~~bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
~~~

Start the master:

~~~bash
GFS_MASTER_HOST=127.0.0.1 python -m gfs.master
~~~

Start at least two chunk servers in separate terminals:

~~~bash
GFS_MASTER_URL=http://127.0.0.1:50052 GFS_CHUNK_URL=http://127.0.0.1:50061 python -m gfs.chunk_server 50061 ./state/chunk-1
GFS_MASTER_URL=http://127.0.0.1:50052 GFS_CHUNK_URL=http://127.0.0.1:50062 python -m gfs.chunk_server 50062 ./state/chunk-2
~~~

A third server is useful for demonstrating re-replication:

~~~bash
GFS_MASTER_URL=http://127.0.0.1:50052 GFS_CHUNK_URL=http://127.0.0.1:50063 python -m gfs.chunk_server 50063 ./state/chunk-3
~~~

Run the interactive client:

~~~bash
python -m gfs.client
~~~

Example session:

~~~text
gfs> create /demo/notes.txt
created
gfs> write /demo/notes.txt hello
written
gfs> append /demo/notes.txt  distributed-systems
appended at offset 5
gfs> read /demo/notes.txt
hello distributed-systems
gfs> ls
/demo/notes.txt
~~~

Programmatic use:

~~~python
from gfs.client import GFSClient

client = GFSClient("http://127.0.0.1:50052")
client.create("/logs/events.txt")
client.write("/logs/events.txt", b"first line\n")
offset = client.append("/logs/events.txt", b"second line\n", request_id="event-0002")
data = client.read("/logs/events.txt", offset=0)
print(offset, data.decode())
~~~

## Configuration

| Variable | Default | Meaning |
|---|---:|---|
| GFS_MASTER_HOST | 127.0.0.1 | Master bind host |
| GFS_MASTER_PORT | 50052 | Master HTTP port |
| GFS_MASTER_URL | http://127.0.0.1:50052 | URL used by chunk servers and clients |
| GFS_METADATA_PATH | state/master.sqlite3 | Master metadata database |
| GFS_HEARTBEAT_INTERVAL | 2 seconds | Heartbeat / maintenance cadence |
| GFS_FAILURE_TIMEOUT | 8 seconds | Server expiry threshold |
| GFS_LEASE_SECONDS | 12 seconds | Primary lease duration |
| GFS_REPLICATION_FACTOR | 2 | Desired replica count |
| GFS_CHUNK_SIZE | 65536 bytes | Maximum chunk payload |
| GFS_REQUEST_TIMEOUT | 3 seconds | HTTP request timeout |
| GFS_LOG_LEVEL | INFO | Python logging level |

At least as many chunk servers as the configured replication factor must be registered before a new chunk can be allocated.

## Tests and quality checks

~~~bash
pytest
pytest --cov=gfs --cov-report=term-missing
ruff check gfs tests
~~~

GitHub Actions runs lint and tests on Python 3.10, 3.11, and 3.12 for pushes and pull requests.

## Failure scenarios to explore

1. **Chunk-server restart:** stop a server, restart it with the same data directory, and observe re-registration and inventory reporting.
2. **Heartbeat timeout:** stop a chunk server and wait longer than the configured failure timeout; the master marks it inactive.
3. **Read fallback:** stop the primary and read from a surviving replica after a new lease is issued.
4. **Re-replication:** with three servers and replication factor two, stop one server and observe repair onto the spare server.
5. **Append retry:** call append twice with the same request ID and identical bytes; the reservation and chunk operation IDs prevent duplicate application.
6. **Stale lease:** attempt a write with an expired or superseded lease epoch; the primary rejects it.

## Background

This project was built to study the architecture and core mechanisms described in the Google File System paper, with particular focus on chunk replication and record-append semantics. Original project reports and presentation PDFs are retained as historical references.

## Roadmap

- [ ] Authenticated node-to-node communication and request authorization.
- [ ] Checksums and periodic scrubbing for silent data corruption.
- [ ] Consensus-backed master metadata and master failover.
- [ ] Integration tests that kill and restart real processes under Docker Compose.
- [ ] A web dashboard for live node, lease, and replica health.
- [ ] Metrics and tracing for request latency, repair throughput, and replication lag.

## Disclaimer

This is an educational distributed-systems simulator. It is not compatible with the production Google File System and should not be used for production data.
