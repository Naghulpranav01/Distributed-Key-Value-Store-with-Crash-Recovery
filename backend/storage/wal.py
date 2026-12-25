import os
import struct
import time
import zlib
from dataclasses import dataclass
from typing import Iterator, Optional, Tuple

# Binary frame header:
# CRC32 (I: 4B) | Timestamp_ns (Q: 8B) | KeySize (I: 4B) | ValueSize (I: 4B) | Tombstone (B: 1B)
HEADER_FORMAT = ">IQIIB"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 21 bytes


@dataclass(slots=True)
class WALRecord:
    crc32: int
    timestamp: int
    key: str
    value: bytes
    tombstone: bool
    file_id: int
    byte_offset: int
    total_size: int


def encode_record(key: str, value: bytes, tombstone: bool, timestamp: Optional[int] = None) -> Tuple[bytes, int, int]:
    """Serialize a record with CRC32 framing. Returns (frame_bytes, crc32, timestamp)."""
    ts = timestamp if timestamp is not None else time.time_ns()
    key_bytes = key.encode("utf-8")
    tomb_byte = 1 if tombstone else 0
    payload_without_crc = struct.pack(">QIIB", ts, len(key_bytes), len(value), tomb_byte) + key_bytes + value
    crc = zlib.crc32(payload_without_crc) & 0xFFFFFFFF
    frame = struct.pack(">I", crc) + payload_without_crc
    return frame, crc, ts


def iter_segment_records(file_path: str, file_id: int) -> Iterator[Tuple[Optional[WALRecord], bool]]:
    """
    Stream records from a segment file.
    Yields (WALRecord, is_corrupted). Stops at first corrupted/partial tail record.
    """
    if not os.path.exists(file_path):
        return

    file_size = os.path.getsize(file_path)
    with open(file_path, "rb") as f:
        offset = 0
        while offset < file_size:
            if offset + HEADER_SIZE > file_size:
                yield None, True
                break

            f.seek(offset)
            header_bytes = f.read(HEADER_SIZE)
            if len(header_bytes) < HEADER_SIZE:
                yield None, True
                break

            crc, ts, key_size, val_size, tomb_byte = struct.unpack(HEADER_FORMAT, header_bytes)
            total_size = HEADER_SIZE + key_size + val_size

            if offset + total_size > file_size:
                yield None, True
                break

            body_bytes = f.read(key_size + val_size)
            if len(body_bytes) < key_size + val_size:
                yield None, True
                break

            # Verify CRC32 over (header_without_crc + body)
            expected_crc = zlib.crc32(header_bytes[4:] + body_bytes) & 0xFFFFFFFF
            if crc != expected_crc:
                yield None, True
                break

            try:
                key = body_bytes[:key_size].decode("utf-8")
            except UnicodeDecodeError:
                yield None, True
                break

            value = body_bytes[key_size:]
            record = WALRecord(
                crc32=crc,
                timestamp=ts,
                key=key,
                value=value,
                tombstone=bool(tomb_byte),
                file_id=file_id,
                byte_offset=offset,
                total_size=total_size,
            )
            yield record, False
            offset += total_size


def read_value_at(file_path: str, byte_offset: int, value_size: int) -> Optional[bytes]:
    """O(1) single-seek read of a value given its exact byte_offset and value_size."""
    if not os.path.exists(file_path):
        return None
    with open(file_path, "rb") as f:
        f.seek(byte_offset)
        header_bytes = f.read(HEADER_SIZE)
        if len(header_bytes) < HEADER_SIZE:
            return None
        crc, ts, key_size, val_size, tomb_byte = struct.unpack(HEADER_FORMAT, header_bytes)
        if tomb_byte:
            return None
        f.seek(byte_offset + HEADER_SIZE + key_size)
        return f.read(value_size)
