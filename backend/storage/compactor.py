import os
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, List

from .keydir import KeyDirEntry
from .wal import HEADER_SIZE, encode_record, iter_segment_records

if TYPE_CHECKING:
    from .engine import BitcaskEngine


@dataclass(slots=True)
class CompactionResult:
    segments_merged: int
    bytes_before: int
    bytes_after: int
    bytes_reclaimed: int
    duration_ms: float
    keys_retained: int


class Compactor:
    """Merges immutable WAL segments, stripping overwritten keys and tombstones."""

    def __init__(self, engine: "BitcaskEngine") -> None:
        self.engine = engine

    def run(self) -> CompactionResult:
        start = time.perf_counter()
        immutable_ids = self.engine.get_immutable_segment_ids()
        if len(immutable_ids) < 1:
            return CompactionResult(
                segments_merged=0,
                bytes_before=0,
                bytes_after=0,
                bytes_reclaimed=0,
                duration_ms=0.0,
                keys_retained=0,
            )

        bytes_before = sum(
            os.path.getsize(self.engine.segment_path(fid))
            for fid in immutable_ids
            if os.path.exists(self.engine.segment_path(fid))
        )

        # Allocate a new compacted segment ID
        compacted_id = self.engine.allocate_compacted_segment_id()
        temp_path = self.engine.segment_path(compacted_id) + ".tmp"
        final_path = self.engine.segment_path(compacted_id)

        new_entries: Dict[str, KeyDirEntry] = {}
        offset = 0

        with open(temp_path, "wb") as out_f:
            for fid in immutable_ids:
                seg_path = self.engine.segment_path(fid)
                if not os.path.exists(seg_path):
                    continue
                for rec, corrupted in iter_segment_records(seg_path, fid):
                    if corrupted or rec is None:
                        break
                    current = self.engine.keydir.get(rec.key)
                    # Only retain if this exact record is still the latest live version in KeyDir
                    if (
                        current is not None
                        and not current.tombstone
                        and current.file_id == fid
                        and current.byte_offset == rec.byte_offset
                    ):
                        frame, crc, ts = encode_record(
                            rec.key, rec.value, tombstone=False, timestamp=rec.timestamp
                        )
                        out_f.write(frame)
                        new_entries[rec.key] = KeyDirEntry(
                            file_id=compacted_id,
                            byte_offset=offset,
                            value_size=len(rec.value),
                            timestamp=ts,
                            tombstone=False,
                            crc32=crc,
                        )
                        offset += len(frame)
            out_f.flush()
            os.fsync(out_f.fileno())

        os.replace(temp_path, final_path)
        bytes_after = os.path.getsize(final_path) if os.path.exists(final_path) else 0

        # Atomically update KeyDir for keys that weren't overwritten during compaction
        self.engine.apply_compaction(immutable_ids, compacted_id, new_entries)

        duration_ms = (time.perf_counter() - start) * 1000.0
        return CompactionResult(
            segments_merged=len(immutable_ids),
            bytes_before=bytes_before,
            bytes_after=bytes_after,
            bytes_reclaimed=max(0, bytes_before - bytes_after),
            duration_ms=round(duration_ms, 2),
            keys_retained=len(new_entries),
        )
