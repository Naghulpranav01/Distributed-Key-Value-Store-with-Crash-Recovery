import asyncio
import time
from typing import Callable, Dict, List, Optional
import httpx


class ClusterCoordinator:
    """3-node Raft-lite Leader-Follower coordinator with heartbeat & failover."""

    def __init__(
        self,
        node_id: str,
        peers: Dict[str, str],
        initial_leader: str = "node-1",
        replication_mode: str = "sync",
        on_log: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self.node_id = node_id
        self.peers = peers  # {peer_id: base_url}
        self.leader_id: Optional[str] = initial_leader
        self.term: int = 1
        self.replication_mode = replication_mode  # "sync" or "async"
        self.on_log = on_log

        self.crashed: bool = False
        self.last_heartbeat_ts: float = time.time()
        self.peer_status: Dict[str, dict] = {
            pid: {"status": "Healthy", "last_seen": time.time(), "role": "leader" if pid == initial_leader else "follower"}
            for pid in peers
        }
        self._client = httpx.AsyncClient(timeout=1.5)
        self._task: Optional[asyncio.Task] = None

    def _log(self, level: str, msg: str) -> None:
        if self.on_log:
            self.on_log(level, msg)

    @property
    def is_leader(self) -> bool:
        return not self.crashed and self.leader_id == self.node_id

    @property
    def role(self) -> str:
        if self.crashed:
            return "crashed"
        return "leader" if self.is_leader else "follower"

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self._client.aclose()

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            if self.crashed:
                continue

            if self.is_leader:
                await self._send_heartbeats()
            else:
                # Check if leader timed out
                if time.time() - self.last_heartbeat_ts > 3.5:
                    await self._run_election()

    async def _send_heartbeats(self) -> None:
        async def ping(pid: str, url: str) -> None:
            try:
                resp = await self._client.post(
                    f"{url}/internal/heartbeat",
                    json={"term": self.term, "leader_id": self.node_id, "replication_mode": self.replication_mode},
                )
                if resp.status_code == 200:
                    self.peer_status[pid] = {"status": "Healthy", "last_seen": time.time(), "role": "follower"}
                else:
                    self.peer_status[pid]["status"] = "Crashed"
            except Exception:
                self.peer_status[pid]["status"] = "Crashed"

        await asyncio.gather(*(ping(pid, url) for pid, url in self.peers.items()))

    async def _run_election(self) -> None:
        self.term += 1
        healthy_nodes = [self.node_id]
        for pid, url in self.peers.items():
            try:
                resp = await self._client.get(f"{url}/health")
                if resp.status_code == 200 and not resp.json().get("crashed", False):
                    healthy_nodes.append(pid)
                    self.peer_status[pid]["status"] = "Healthy"
            except Exception:
                self.peer_status[pid]["status"] = "Crashed"

        new_leader = sorted(healthy_nodes)[0]
        self.leader_id = new_leader
        self.last_heartbeat_ts = time.time()
        self._log("WARN", f"Leader election (term {self.term}): {new_leader} elected as new Leader")

    def receive_heartbeat(self, term: int, leader_id: str, replication_mode: str) -> None:
        if self.crashed:
            return
        if term >= self.term:
            self.term = term
            self.leader_id = leader_id
            self.replication_mode = replication_mode
            self.last_heartbeat_ts = time.time()
            for pid in self.peer_status:
                if pid == leader_id:
                    self.peer_status[pid]["role"] = "leader"
                    self.peer_status[pid]["status"] = "Healthy"
                    self.peer_status[pid]["last_seen"] = time.time()

    async def replicate_write(self, op: str, key: str, value: Optional[str] = None) -> None:
        async def send(pid: str, url: str) -> None:
            try:
                await self._client.post(
                    f"{url}/internal/replicate",
                    json={"op": op, "key": key, "value": value, "term": self.term},
                )
            except Exception:
                self.peer_status[pid]["status"] = "Crashed"

        if self.replication_mode == "sync":
            await asyncio.gather(*(send(pid, url) for pid, url in self.peers.items()))
        else:
            for pid, url in self.peers.items():
                asyncio.create_task(send(pid, url))

    async def forward_to_leader(self, method: str, path: str, json_body: Optional[dict] = None) -> httpx.Response:
        if not self.leader_id or self.leader_id not in self.peers:
            raise RuntimeError("No healthy leader available")
        url = f"{self.peers[self.leader_id]}{path}"
        return await self._client.request(method, url, json=json_body)
