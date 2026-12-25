import os
import re
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

from .compactor import CompactionResult, Compactor
from .keydir import KeyDir, KeyDirEntry
from .wal import HEADER_SIZE, encode_record, iter_segment_records, read_value_at

SEGMENT_PATTERN = re.compile(r"^segment_(\d+)\.wal$")


@dataclass(slots=True)
class WriteResult:
    key: str
    file_id: int
    byte_offset: int
    crc32: int
    timestamp: int
    latency_ms: float


@dataclass(slots=True)
class RecoveryStats:
    records_recovered: int
    corrupted_tail_discarded: int
    segments_scanned: int
    duration_ms: float


class BitcaskEngine:
    """Bitcask-inspired append-only log-structured storage engine."""

    def __init__(
        self,
        data_dir: str,
        segment_max_bytes: int = 64 * 1024,
        fsync_mode: str = "strict",
        on_log: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self.data_dir = data_dir
        self.segment_max_bytes = segment_max_bytes
        self.fsync_mode = fsync_mode  # "strict" or "async"
        self.on_log = on_log

        os.makedirs(self.data_dir, exist_ok=True)
        self.keydir = KeyDir()
        self.compactor = Compactor(self)

        self._write_lock = threading.Lock()
        self._active_file_id: int = 1
        self._active_file = None
        self._active_offset: int = 0
        self._compacted_ids: List[int] = []
        self._crashed: bool = False

        self.recovery_stats = self.recover()

    def _log(self, level: str, msg: str) -> None:
        if self.on_log:
            self.on_log(level, msg)

    def segment_path(self, file_id: int) -> str:
        return os.path.join(self.data_dir, f"segment_{file_id:06d}.wal")

    def _list_segment_ids(self) -> List[int]:
        ids = []
        for name in os.listdir(self.data_dir):
            m = SEGMENT_PATTERN.match(name)
            if m:
                ids.append(int(m.group(1)))
        return sorted(ids)

    def recover(self) -> RecoveryStats:
        """Scan all segments in order, validate CRC32, discard partial tails, rebuild KeyDir."""
        start = time.perf_counter()
        self.keydir.clear()
        self._crashed = False

        segment_ids = self._list_segment_ids()
        records_recovered = 0
        corrupted_tail = 0

        for fid in segment_ids:
            path = self.segment_path(fid)
            valid_end_offset = 0
            for rec, corrupted in iter_segment_records(path, fid):
                if corrupted or rec is None:
                    corrupted_tail += 1
                    # Truncate corrupted/partial tail bytes
                    with open(path, "r+b") as f:
                        f.truncate(valid_end_offset)
                    self._log(
                        "WARN",
                        f"CRC32 mismatch or partial tail in segment_{fid:06d}.wal at offset {valid_end_offset}; truncated",
                    )
                    break
                self.keydir.put(
                    rec.key,
                    KeyDirEntry(
                        file_id=fid,
                        byte_offset=rec.byte_offset,
                        value_size=len(rec.value),
                        timestamp=rec.timestamp,
                        tombstone=rec.tombstone,
                        crc32=rec.crc32,
                    ),
                )
                valid_end_offset = rec.byte_offset + rec.total_size
                records_recovered += 1

        if segment_ids:
            self._active_file_id = segment_ids[-1]
        else:
            self._active_file_id = 1

        active_path = self.segment_path(self._active_file_id)
        if self._active_file is not None:
            self._active_file.close()
        self._active_file = open(active_path, "ab+")
        self._active_offset = os.path.getsize(active_path)

        duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
        self._log(
            "INFO",
            f"WAL recovery complete: {records_recovered} records, {corrupted_tail} tail truncations in {duration_ms}ms",
        )
        return RecoveryStats(
            records_recovered=records_recovered,
            corrupted_tail_discarded=corrupted_tail,
            segments_scanned=len(segment_ids),
            duration_ms=duration_ms,
        )

    def _rotate_if_needed(self) -> None:
        if self._active_offset >= self.segment_max_bytes:
            old_id = self._active_file_id
            if self._active_file is not None:
                self._active_file.flush()
                self._active_file.close()
            self._active_file_id = max(self._list_segment_ids() or [0]) + 1
            new_path = self.segment_path(self._active_file_id)
            self._active_file = open(new_path, "ab+")
            self._active_offset = 0
            self._log(
                "INFO",
                f"Rotated WAL segment_{old_id:06d}.wal -> segment_{self._active_file_id:06d}.wal",
            )

    def put(self, key: str, value: str | bytes) -> WriteResult:
        if self._crashed:
            raise RuntimeError("Node is in crashed state")
        start = time.perf_counter()
        val_bytes = value.encode("utf-8") if isinstance(value, str) else value
        frame, crc, ts = encode_record(key, val_bytes, tombstone=False)

        with self._write_lock:
            self._rotate_if_needed()
            offset = self._active_offset
            fid = self._active_file_id
            self._active_file.write(frame)
            self._active_file.flush()
            if self.fsync_mode == "strict":
                os.fsync(self._active_file.fileno())
            self._active_offset += len(frame)

            self.keydir.put(
                key,
                KeyDirEntry(
                    file_id=fid,
                    byte_offset=offset,
                    value_size=len(val_bytes),
                    timestamp=ts,
                    tombstone=False,
                    crc32=crc,
                ),
            )

        latency_ms = round((time.perf_counter() - start) * 1000.0, 3)
        return WriteResult(
            key=key,
            file_id=fid,
            byte_offset=offset,
            crc32=crc,
            timestamp=ts,
            latency_ms=latency_ms,
        )

    def get(self, key: str) -> Tuple[Optional[str], Optional[KeyDirEntry], float]:
        if self._crashed:
            raise RuntimeError("Node is in crashed state")
        start = time.perf_counter()
        entry = self.keydir.get(key)
        if entry is None or entry.tombstone:
            return None, entry, round((time.perf_counter() - start) * 1000.0, 3)

        val_bytes = read_value_at(
            self.segment_path(entry.file_id), entry.byte_offset, entry.value_size
        )
        latency_ms = round((time.perf_counter() - start) * 1000.0, 3)
        if val_bytes is None:
            return None, entry, latency_ms
        return val_bytes.decode("utf-8", errors="replace"), entry, latency_ms

    def delete(self, key: str) -> WriteResult:
        if self._crashed:
            raise RuntimeError("Node is in crashed state")
        start = time.perf_counter()
        frame, crc, ts = encode_record(key, b"", tombstone=True)

        with self._write_lock:
            self._rotate_if_needed()
            offset = self._active_offset
            fid = self._active_file_id
            self._active_file.write(frame)
            self._active_file.flush()
            if self.fsync_mode == "strict":
                os.fsync(self._active_file.fileno())
            self._active_offset += len(frame)

            self.keydir.put(
                key,
                KeyDirEntry(
                    file_id=fid,
                    byte_offset=offset,
                    value_size=0,
                    timestamp=ts,
                    tombstone=True,
                    crc32=crc,
                ),
            )

        latency_ms = round((time.perf_counter() - start) * 1000.0, 3)
        return WriteResult(
            key=key,
            file_id=fid,
            byte_offset=offset,
            crc32=crc,
            timestamp=ts,
            latency_ms=latency_ms,
        )

    def get_immutable_segment_ids(self) -> List[int]:
        with self._write_lock:
            return [fid for fid in self._list_segment_ids() if fid < self._active_file_id]

    def allocate_compacted_segment_id(self) -> int:
        with self._write_lock:
            # Use a temporary high ID or next available ID; we'll place it before active
            all_ids = self._list_segment_ids()
            return (max(all_ids) + 1) if all_ids else 1

    def apply_compaction(
        self,
        old_ids: List[int],
        compacted_id: int,
        new_entries: Dict[str, KeyDirEntry],
    ) -> None:
        with self._write_lock:
            for key, new_entry in new_entries.items():
                current = self.keydir.get(key)
                if current is not None and current.file_id in old_ids:
                    self.keydir.put(key, new_entry)

            # Remove tombstones whose latest record was in old_ids
            for key, entry in self.keydir.items(include_tombstones=True):
                if entry.tombstone and entry.file_id in old_ids:
                    self.keydir.delete(key)

            # Delete old immutable segment files
            for fid in old_ids:
                path = self.segment_path(fid)
                if os.path.exists(path):
                    os.remove(path)

    def compact(self) -> CompactionResult:
        if self._crashed:
            raise RuntimeError("Node is in crashed state")
        res = self.compactor.run()
        self._log(
            "INFO",
            f"Compaction finished: merged {res.segments_merged} segments, reclaimed {res.bytes_reclaimed} bytes in {res.duration_ms}ms",
        )
        return res

    def get_segment_stats(self) -> List[dict]:
        """Return per-segment disk usage and live vs dead/stale byte breakdown."""
        live_by_file: Dict[int, int] = {}
        for key, entry in self.keydir.items(include_tombstones=False):
            rec_size = HEADER_SIZE + len(key.encode("utf-8")) + entry.value_size
            live_by_file[entry.file_id] = live_by_file.get(entry.file_id, 0) + rec_size

        stats = []
        for fid in self._list_segment_ids():
            path = self.segment_path(fid)
            total_bytes = os.path.getsize(path) if os.path.exists(path) else 0
            live_bytes = min(total_bytes, live_by_file.get(fid, 0))
            dead_bytes = max(0, total_bytes - live_bytes)
            stats.append(
                {
                    "file_id": fid,
                    "filename": f"segment_{fid:06d}.wal",
                    "is_active": fid == self._active_file_id,
                    "total_bytes": total_bytes,
                    "live_bytes": live_bytes,
                    "dead_bytes": dead_bytes,
                    "live_pct": round((live_bytes / total_bytes) * 100, 1) if total_bytes > 0 else 0.0,
                }
            )
        return stats

    def total_disk_bytes(self) -> int:
        return sum(
            os.path.getsize(self.segment_path(fid))
            for fid in self._list_segment_ids()
            if os.path.exists(self.segment_path(fid))
        )

    def simulate_crash(self) -> None:
        self._crashed = True
        if self._active_file is not None:
            self._active_file.close()
            self._active_file = None
        self.keydir.clear()
        self._log("ERROR", "Simulated abrupt SIGKILL crash! In-memory KeyDir wiped.")

    def close(self) -> None:
        if self._active_file is not None:
            self._active_file.flush()
            self._active_file.close()
            self._active_file = None
