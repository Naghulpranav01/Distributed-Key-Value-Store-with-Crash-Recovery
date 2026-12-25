# Distributed Key-Value Store with Crash Recovery

A production-grade, Bitcask-inspired **Distributed Key-Value Store** featuring an append-only Write-Ahead Log (WAL) with CRC32 framing, $O(1)$ in-memory `KeyDir` index, background log compaction, a 3-node Raft-lite replication & failover cluster, and a real-time **React Observability & Chaos Testing Dashboard**.

## Architecture

```mermaid
flowchart LR
    UI["React Chaos & Observability Dashboard (:3000)"] -->|REST + WebSocket| N1["Node 1 (:8001) - Leader"]
    UI -->|REST + WebSocket| N2["Node 2 (:8002) - Follower"]
    UI -->|REST + WebSocket| N3["Node 3 (:8003) - Follower"]
    N1 <-->|Heartbeat & Replication| N2
    N1 <-->|Heartbeat & Replication| N3
    N2 <-->|Election| N3
    N1 --> WAL1["Append-Only WAL + KeyDir"]
    N2 --> WAL2["Append-Only WAL + KeyDir"]
    N3 --> WAL3["Append-Only WAL + KeyDir"]
```

## Design Trade-Offs
- **Why Bitcask/WAL over B-Tree?**
  - **Sequential I/O:** All writes (`PUT`, `DELETE` tombstones) append sequentially to the active WAL segment, avoiding random disk seeks and write amplification from in-place B-Tree page splits.
  - **$O(1)$ Reads:** Every `GET` performs a single hash-table lookup in `KeyDir` followed by one `pread`/`seek` at the exact `byte_offset`.
  - **Fast Crash Recovery:** Startup replays WAL segments sequentially, validates `CRC32` checksums, and truncates any partial/corrupted tail writes.
- **Why `KeyDir` fits in RAM?**
  - `KeyDir` stores only `{ file_id, byte_offset, value_size, timestamp, tombstone, crc32 }` per key—never the value payload—keeping memory overhead small (~64–100 bytes per key).

## Quick Start (Docker Compose)

```bash
docker compose up --build
```

- **Observability Dashboard:** `http://localhost:3000`
- **Node 1 / 2 / 3 APIs:** `http://localhost:8001`, `http://localhost:8002`, `http://localhost:8003`
- **Prometheus Metrics:** `http://localhost:8001/metrics`

## Running Tests & Benchmarks Locally

```bash
# Crash recovery & compaction chaos tests
python3 -m unittest tests/test_crash_recovery.py -v

# Strict fsync vs Async buffered benchmark (generates BENCHMARKS.md)
python3 benchmarks/run_bench.py
```
