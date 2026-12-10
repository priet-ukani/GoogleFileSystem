# Design notes

## Write path

1. The client asks the master to locate or allocate a file chunk.
2. The master returns the chunk handle, replica locations, and a lease containing the primary ID, expiry, and epoch.
3. The client sends the write to the leased primary.
4. The primary asks the master to validate its lease epoch.
5. The primary forwards the operation ID, offset, and payload to each replica.
6. Each replica commits bytes and the operation ledger in one SQLite transaction.
7. The primary commits the same operation locally and acknowledges the client.

The primary is the serialization point for a chunk. This simulator uses synchronous HTTP forwarding to keep the protocol visible and easy to trace; it does not implement production GFS pipelined data flow.

## Durable operation IDs

Each operation ID is stored with a digest of the operation type, offset, and bytes. A retry with the same ID and digest returns the prior result without applying the mutation again. Reusing an ID with different data is rejected. Chunk bytes and the operation ledger share one SQLite transaction, so a process crash cannot commit one without the other.

The guarantee is bounded by the durability of participating replicas and the lifetime of their persisted state. It is not a claim of exactly-once delivery across arbitrary network partitions or loss of every replica.

## Lease epochs

A lease record contains a primary server, epoch, and expiry timestamp. When the lease expires or its primary is unavailable, the master chooses an active replica and increments the epoch. A chunk server validates the lease against the master before accepting a client write, rejecting stale epochs.

This is a simplified fencing mechanism. A production design needs stronger treatment of clock assumptions, master failover, request authentication, and lease revocation under partitions.

## Append reservations

The master stores append request IDs, payload digests, sizes, offsets, and status in a transaction. A retry with the same request ID and digest returns the original offset. A different digest under the same ID is rejected. The master advances visible file length only through a contiguous sequence of committed reservations.

The current append API accepts a single reservation no larger than one configured chunk. Callers should split larger records into application-level records until multi-chunk append transactions are implemented.

## Failure detection and repair

Chunk servers periodically report their IDs and known chunk handles. The master marks a server inactive after the heartbeat timeout. Its maintenance loop finds chunks with fewer active replicas than the configured target, chooses a live source and an unassigned target, and requests a snapshot copy. The snapshot includes both chunk bytes and the idempotency ledger.

Repair is best-effort and retried on later maintenance cycles. This implementation does not yet include checksum verification, bandwidth throttling, replica balancing, tombstones/garbage collection, or repair scheduling priorities.

## Persistence model

- Master: SQLite database in WAL mode for file metadata, servers, replicas, leases, and append reservations.
- Chunk server: one SQLite database per data directory for chunk bytes and operation IDs.
- Stable server identity: a small server_id file in the chunk-server data directory.

Back up the master database and chunk-server data directories together. Deleting a node's state directory changes its identity and discards its local replica data.

## Known limitations

- One master process; no consensus or automatic master failover.
- HTTP JSON and base64 payloads are for clarity, not throughput.
- No authentication, TLS configuration, authorization, or multi-tenant isolation.
- No background checksum scrubbing or corrupted-replica quarantine.
- No garbage collection for deleted files/chunks.
- Append reservation is one chunk per request.
- No full process-level chaos suite yet; current unit tests cover storage transactions, metadata allocation, leases, append reservations, and API basics.
- Directory paths are normalized file-name prefixes; there is no full directory inode model.
