import asyncio
import json
import os
import random
import time
from collections import deque
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel

from cluster.coordinator import ClusterCoordinator
from storage.engine import BitcaskEngine

NODE_ID = os.getenv("NODE_ID", "node-1")
DATA_DIR = os.getenv("DATA_DIR", f"/tmp/kvstore/{NODE_ID}")
SEGMENT_MAX_BYTES = int(os.getenv("SEGMENT_MAX_BYTES", str(64 * 1024)))
INITIAL_LEADER = os.getenv("INITIAL_LEADER", "node-1")

# Parse PEERS env: "node-2=http://node-2:8000,node-3=http://node-3:8000"
def _parse_peers() -> Dict[str, str]:
    raw = os.getenv("PEERS", "")
    peers: Dict[str, str] = {}
    for item in raw.split(","):
        item = item.strip()
        if "=" in item:
            pid, url = item.split("=", 1)
            peers[pid.strip()] = url.strip()
    return peers


logs_buffer: deque[dict] = deque(maxlen=200)
ws_clients: List[WebSocket] = []

# Runtime metrics
metrics_state = {
    "puts_total": 0,
    "gets_total": 0,
    "deletes_total": 0,
    "compactions_total": 0,
    "crashes_total": 0,
    "latencies_ms": deque(maxlen=500),
}


def emit_log(level: str, message: str) -> None:
    entry = {
        "ts": time.strftime("%H:%M:%S"),
        "node": NODE_ID,
        "level": level,
        "message": message,
    }
    logs_buffer.append(entry)


engine = BitcaskEngine(
    data_dir=DATA_DIR,
    segment_max_bytes=SEGMENT_MAX_BYTES,
    fsync_mode="strict",
    on_log=emit_log,
)
coordinator = ClusterCoordinator(
    node_id=NODE_ID,
    peers=_parse_peers(),
    initial_leader=INITIAL_LEADER,
    replication_mode="sync",
    on_log=emit_log,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    coordinator.start()
    yield
    await coordinator.stop()
    engine.close()


app = FastAPI(title=f"Bitcask KV Node ({NODE_ID})", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class PutRequest(BaseModel):
    value: str


class HeartbeatRequest(BaseModel):
    term: int
    leader_id: str
    replication_mode: str


class ReplicateRequest(BaseModel):
    op: str
    key: str
    value: Optional[str] = None
    term: int


class ConfigRequest(BaseModel):
    fsync_mode: Optional[str] = None
    replication_mode: Optional[str] = None


class BenchmarkRequest(BaseModel):
    total_ops: int = 1000
    read_ratio: float = 0.5
    fsync_mode: str = "async"


def _percentile(data: List[float], p: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    idx = min(len(s) - 1, max(0, int(len(s) * p / 100.0)))
    return round(s[idx], 3)


@app.get("/health")
async def health():
    return {
        "node_id": NODE_ID,
        "role": coordinator.role,
        "leader_id": coordinator.leader_id,
        "crashed": coordinator.crashed,
        "term": coordinator.term,
    }


@app.put("/kv/{key}")
async def put_key(key: str, req: PutRequest):
    if coordinator.crashed:
        raise HTTPException(status_code=503, detail="Node is crashed")
    if not coordinator.is_leader:
        try:
            resp = await coordinator.forward_to_leader("PUT", f"/kv/{key}", {"value": req.value})
            return resp.json()
        except Exception as e:
            raise HTTPException(status_code=503, detail=str(e))

    res = engine.put(key, req.value)
    metrics_state["puts_total"] += 1
    metrics_state["latencies_ms"].append(res.latency_ms)
    await coordinator.replicate_write("put", key, req.value)
    emit_log("INFO", f"PUT {key} -> seg_{res.file_id:06d}@{res.byte_offset} (crc={hex(res.crc32)}, {res.latency_ms}ms)")
    return {
        "status": "ok",
        "key": key,
        "file_id": res.file_id,
        "byte_offset": res.byte_offset,
        "crc32": hex(res.crc32),
        "timestamp": res.timestamp,
        "latency_ms": res.latency_ms,
        "node_id": NODE_ID,
    }


@app.get("/kv/{key}")
async def get_key(key: str, read_from_leader: bool = Query(default=False)):
    if coordinator.crashed:
        raise HTTPException(status_code=503, detail="Node is crashed")
    if read_from_leader and not coordinator.is_leader:
        resp = await coordinator.forward_to_leader("GET", f"/kv/{key}")
        return resp.json()

    val, entry, latency_ms = engine.get(key)
    metrics_state["gets_total"] += 1
    metrics_state["latencies_ms"].append(latency_ms)
    if val is None:
        raise HTTPException(status_code=404, detail="Key not found")
    return {
        "key": key,
        "value": val,
        "file_id": entry.file_id if entry else None,
        "byte_offset": entry.byte_offset if entry else None,
        "crc32": hex(entry.crc32) if entry else None,
        "latency_ms": latency_ms,
        "node_id": NODE_ID,
    }


@app.delete("/kv/{key}")
async def delete_key(key: str):
    if coordinator.crashed:
        raise HTTPException(status_code=503, detail="Node is crashed")
    if not coordinator.is_leader:
        resp = await coordinator.forward_to_leader("DELETE", f"/kv/{key}")
        return resp.json()

    res = engine.delete(key)
    metrics_state["deletes_total"] += 1
    metrics_state["latencies_ms"].append(res.latency_ms)
    await coordinator.replicate_write("delete", key)
    emit_log("INFO", f"DELETE (tombstone) {key} -> seg_{res.file_id:06d}@{res.byte_offset}")
    return {
        "status": "deleted",
        "key": key,
        "file_id": res.file_id,
        "byte_offset": res.byte_offset,
        "crc32": hex(res.crc32),
        "latency_ms": res.latency_ms,
    }


@app.post("/admin/compact")
async def compact():
    if coordinator.crashed:
        raise HTTPException(status_code=503, detail="Node is crashed")
    res = engine.compact()
    metrics_state["compactions_total"] += 1
    return {
        "segments_merged": res.segments_merged,
        "bytes_before": res.bytes_before,
        "bytes_after": res.bytes_after,
        "bytes_reclaimed": res.bytes_reclaimed,
        "duration_ms": res.duration_ms,
        "keys_retained": res.keys_retained,
    }


@app.post("/admin/crash")
async def crash_node():
    coordinator.crashed = True
    engine.simulate_crash()
    metrics_state["crashes_total"] += 1
    return {"status": "crashed", "node_id": NODE_ID}


@app.post("/admin/recover")
async def recover_node():
    coordinator.crashed = False
    coordinator.last_heartbeat_ts = time.time()
    stats = engine.recover()
    return {
        "status": "recovered",
        "node_id": NODE_ID,
        "records_recovered": stats.records_recovered,
        "corrupted_tail_discarded": stats.corrupted_tail_discarded,
        "segments_scanned": stats.segments_scanned,
        "duration_ms": stats.duration_ms,
    }


@app.get("/admin/keys")
async def list_keys(include_tombstones: bool = Query(default=False)):
    items = engine.keydir.items(include_tombstones=include_tombstones)
    return {
        "keys": [
            {
                "key": k,
                "file_id": e.file_id,
                "byte_offset": e.byte_offset,
                "value_size": e.value_size,
                "tombstone": e.tombstone,
                "crc32": hex(e.crc32),
                "timestamp": e.timestamp,
            }
            for k, e in items[:500]
        ],
        "total": len(items),
    }


@app.get("/admin/segments")
async def list_segments():
    return {"segments": engine.get_segment_stats(), "total_disk_bytes": engine.total_disk_bytes()}


@app.post("/admin/config")
async def update_config(req: ConfigRequest):
    if req.fsync_mode in ("strict", "async"):
        engine.fsync_mode = req.fsync_mode
        emit_log("INFO", f"fsync_mode set to {req.fsync_mode}")
    if req.replication_mode in ("sync", "async"):
        coordinator.replication_mode = req.replication_mode
        emit_log("INFO", f"replication_mode set to {req.replication_mode}")
    return {"fsync_mode": engine.fsync_mode, "replication_mode": coordinator.replication_mode}


@app.post("/admin/benchmark")
async def run_benchmark(req: BenchmarkRequest):
    if coordinator.crashed:
        raise HTTPException(status_code=503, detail="Node is crashed")
    prev_fsync = engine.fsync_mode
    engine.fsync_mode = req.fsync_mode
    latencies: List[float] = []
    start = time.perf_counter()

    for i in range(req.total_ops):
        if random.random() < req.read_ratio and i > 0:
            k = f"bench_{random.randint(0, max(0, i - 1)) % 500}"
            _, _, lat = engine.get(k)
            latencies.append(lat)
            metrics_state["gets_total"] += 1
        else:
            k = f"bench_{i % 500}"
            res = engine.put(k, f"payload_{i}_" + ("x" * 64))
            latencies.append(res.latency_ms)
            metrics_state["puts_total"] += 1

    total_sec = max(0.001, time.perf_counter() - start)
    engine.fsync_mode = prev_fsync
    ops_sec = round(req.total_ops / total_sec, 1)
    p50 = _percentile(latencies, 50)
    p95 = _percentile(latencies, 95)
    p99 = _percentile(latencies, 99)
    emit_log("INFO", f"Benchmark ({req.total_ops} ops, {req.fsync_mode}): {ops_sec} ops/s, p99={p99}ms")
    return {
        "total_ops": req.total_ops,
        "ops_per_sec": ops_sec,
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "duration_sec": round(total_sec, 3),
        "disk_bytes": engine.total_disk_bytes(),
    }


@app.get("/admin/metrics")
async def admin_metrics():
    lats = list(metrics_state["latencies_ms"])
    return {
        "node_id": NODE_ID,
        "role": coordinator.role,
        "leader_id": coordinator.leader_id,
        "crashed": coordinator.crashed,
        "term": coordinator.term,
        "fsync_mode": engine.fsync_mode,
        "replication_mode": coordinator.replication_mode,
        "live_keys": engine.keydir.live_count(),
        "total_keys": engine.keydir.total_count(),
        "disk_bytes": engine.total_disk_bytes(),
        "active_segment_id": engine._active_file_id,
        "puts_total": metrics_state["puts_total"],
        "gets_total": metrics_state["gets_total"],
        "deletes_total": metrics_state["deletes_total"],
        "p50_ms": _percentile(lats, 50),
        "p95_ms": _percentile(lats, 95),
        "p99_ms": _percentile(lats, 99),
        "peers": coordinator.peer_status,
        "logs": list(logs_buffer)[-40:],
    }


@app.get("/metrics", response_class=PlainTextResponse)
async def prometheus_metrics():
    lats = list(metrics_state["latencies_ms"])
    lines = [
        f'kv_puts_total{{node="{NODE_ID}"}} {metrics_state["puts_total"]}',
        f'kv_gets_total{{node="{NODE_ID}"}} {metrics_state["gets_total"]}',
        f'kv_deletes_total{{node="{NODE_ID}"}} {metrics_state["deletes_total"]}',
        f'kv_live_keys{{node="{NODE_ID}"}} {engine.keydir.live_count()}',
        f'kv_disk_bytes{{node="{NODE_ID}"}} {engine.total_disk_bytes()}',
        f'kv_latency_p50_ms{{node="{NODE_ID}"}} {_percentile(lats, 50)}',
        f'kv_latency_p95_ms{{node="{NODE_ID}"}} {_percentile(lats, 95)}',
        f'kv_latency_p99_ms{{node="{NODE_ID}"}} {_percentile(lats, 99)}',
        f'kv_node_crashed{{node="{NODE_ID}"}} {1 if coordinator.crashed else 0}',
    ]
    return "\n".join(lines) + "\n"


@app.post("/internal/heartbeat")
async def internal_heartbeat(req: HeartbeatRequest):
    coordinator.receive_heartbeat(req.term, req.leader_id, req.replication_mode)
    return {"status": "ok", "node_id": NODE_ID}


@app.post("/internal/replicate")
async def internal_replicate(req: ReplicateRequest):
    if coordinator.crashed:
        raise HTTPException(status_code=503, detail="Node is crashed")
    if req.op == "put" and req.value is not None:
        engine.put(req.key, req.value)
    elif req.op == "delete":
        engine.delete(req.key)
    return {"status": "replicated"}


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    ws_clients.append(ws)
    try:
        while True:
            payload = await admin_metrics()
            await ws.send_text(json.dumps(payload))
            await asyncio.sleep(1.0)
    except WebSocketDisconnect:
        if ws in ws_clients:
            ws_clients.remove(ws)
    except Exception:
        if ws in ws_clients:
            ws_clients.remove(ws)
