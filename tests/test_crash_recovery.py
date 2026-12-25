import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "backend")))

from storage.engine import BitcaskEngine


class TestCrashRecovery(unittest.TestCase):
    def test_1000_keys_and_partial_wal_truncation(self):
        """Write 1,000 keys, truncate last WAL bytes to simulate partial disk corruption, restart, assert 100% integrity."""
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = BitcaskEngine(data_dir=tmpdir, segment_max_bytes=64 * 1024, fsync_mode="async")
            for i in range(1000):
                engine.put(f"key_{i:04d}", f"value_{i:04d}_payload")

            active_path = engine.segment_path(engine._active_file_id)
            engine.close()

            # Append a partial/corrupted tail write (simulating mid-write crash)
            with open(active_path, "ab") as f:
                f.write(b"\xde\xad\xbe\xef\x00\x01\x02partial_corrupt_tail")

            # Restart engine and replay WAL
            recovered_engine = BitcaskEngine(data_dir=tmpdir, segment_max_bytes=64 * 1024, fsync_mode="async")
            self.assertGreaterEqual(recovered_engine.recovery_stats.corrupted_tail_discarded, 1)
            self.assertEqual(recovered_engine.keydir.live_count(), 1000)

            for i in range(1000):
                val, entry, _ = recovered_engine.get(f"key_{i:04d}")
                self.assertEqual(val, f"value_{i:04d}_payload")
                self.assertIsNotNone(entry)
            recovered_engine.close()

    def test_tombstones_and_compaction(self):
        """Overwrite keys, delete some with tombstones, compact, and verify reclaimed bytes and data integrity."""
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = BitcaskEngine(data_dir=tmpdir, segment_max_bytes=4096, fsync_mode="async")
            for i in range(200):
                engine.put(f"k_{i}", "A" * 50)
            # Overwrite first 100 keys
            for i in range(100):
                engine.put(f"k_{i}", "B" * 50)
            # Delete keys 100..149
            for i in range(100, 150):
                engine.delete(f"k_{i}")

            res = engine.compact()
            self.assertGreater(res.segments_merged, 0)
            self.assertGreater(res.bytes_reclaimed, 0)

            # Verify live keys
            for i in range(100):
                val, _, _ = engine.get(f"k_{i}")
                self.assertEqual(val, "B" * 50)
            for i in range(100, 150):
                val, _, _ = engine.get(f"k_{i}")
                self.assertIsNone(val)
            for i in range(150, 200):
                val, _, _ = engine.get(f"k_{i}")
                self.assertEqual(val, "A" * 50)
            engine.close()


if __name__ == "__main__":
    unittest.main()
