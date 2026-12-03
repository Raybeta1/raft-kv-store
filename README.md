# Raft-Replicated Key-Value Store

A linearizable key-value store in Go. It replicates writes with Raft (built from scratch) and serves the API over gRPC.

- **Raft**: leader election, log replication with fast conflict backtracking, leader no-op on election, group-commit fsync on the leader
- **Linearizable reads via ReadIndex**: the leader records its commit index, then confirms with a heartbeat quorum that it is still leader. A deposed leader cannot serve stale data.
- **Durability**: a CRC-32C checked write-ahead log, fsynced before any append is acknowledged. Torn tail writes are truncated on recovery; corruption mid-file is reported.
- **Snapshots and log compaction**: snapshots are written atomically (write to a temp file, fsync, rename). Lagging or restarted nodes catch up from snapshot + log through `InstallSnapshot`.
- **Exactly-once writes**: each write carries a `(client_id, seq)` pair, so client retries are deduplicated.
- **Testing**: Porcupine linearizability checks over randomized histories with injected partitions, crashes/restarts, message loss and reordering

## Layout

| Path | What |
|---|---|
| `raft/` | consensus core (transport/storage agnostic) |
| `wal/` | write-ahead log + snapshot file |
| `kv/` | replicated state machine, client (Clerk), linearizability test |
| `transport/` | gRPC bindings for Raft and KV |
| `node/` | wires WAL + Raft + KV + gRPC into a server |
| `internal/memnet/` | in-memory faulty network for tests |
| `cmd/kvserver`, `cmd/kvctl`, `cmd/kvbench` | server, CLI, benchmark |

## Run

```bash
docker compose up -d --build
docker compose exec node1 kvctl -peers 1=node1:7000,2=node2:7000,3=node3:7000 put hello world
docker compose exec node1 kvctl -peers 1=node1:7000,2=node2:7000,3=node3:7000 status
```

Or locally: `make build`, then start three `bin/kvserver -id N -peers 1=localhost:7001,2=localhost:7002,3=localhost:7003 -data data/N`.

## Test and measure

Requires Go 1.26 or newer (the version in `go.mod`).

```bash
make test        # unit + chaos + linearizability + gRPC end-to-end tests, with -race
make lincheck    # 50 randomized fault-injected histories checked by Porcupine
make bench       # throughput/latency and leader-failover time on a local 3-node cluster
```

Results measured in a shared cloud container (a 3-node cluster in one process, gRPC over loopback, fsync on). Numbers on your machine will differ:

- Linearizability: **20 histories, 427,499 operations**, all linearizable (6 clients, 3 nodes; partitions, crashes, 5% message loss, reordering)
- Throughput: **~23,000 ops/s** (64 clients, 50% reads, 64 B values), p50 2.5 ms, p99 8 ms
- Leader failover (client-visible, kill leader to next acknowledged write): **median ~520 ms** over 5 runs (election timeout 300–600 ms)
- Sanity check: when reads skipped ReadIndex, the checker flagged the history as non-linearizable straight away

GitHub Actions runs `go vet`, `go test -race`, and a 10-history linearizability check on every push and pull request (`.github/workflows/ci.yml`).
