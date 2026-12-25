from dataclasses import dataclass
from typing import Dict, List, Optional
import threading


@dataclass(slots=True)
class KeyDirEntry:
    file_id: int
    byte_offset: int
    value_size: int
    timestamp: int
    tombstone: bool = False
    crc32: int = 0


class KeyDir:
    """Thread-safe in-memory hash index mapping keys to disk locations."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._entries: Dict[str, KeyDirEntry] = {}

    def put(self, key: str, entry: KeyDirEntry) -> None:
        with self._lock:
            self._entries[key] = entry

    def get(self, key: str) -> Optional[KeyDirEntry]:
        with self._lock:
            return self._entries.get(key)

    def delete(self, key: str) -> None:
        with self._lock:
            self._entries.pop(key, None)

    def items(self, include_tombstones: bool = False) -> List[tuple[str, KeyDirEntry]]:
        with self._lock:
            if include_tombstones:
                return list(self._entries.items())
            return [(k, v) for k, v in self._entries.items() if not v.tombstone]

    def live_count(self) -> int:
        with self._lock:
            return sum(1 for v in self._entries.values() if not v.tombstone)

    def total_count(self) -> int:
        with self._lock:
            return len(self._entries)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
