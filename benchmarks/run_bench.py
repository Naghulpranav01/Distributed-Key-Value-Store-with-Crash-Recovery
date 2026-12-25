import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "backend")))

from storage.engine import BitcaskEngine


def percentile(values, p):
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(len(s) * p / 100.0)))
    return s[idx]


def bench_mode(fsync_mode: str, num_ops: int = 2000):
    with tempfile.TemporaryDirectory() as tmpdir:
        engine = BitcaskEngine(data_dir=tmpdir, segment_max_bytes=64 * 1024, fsync_mode=fsync_mode)

        write_lats = []
        t0 = time.perf_counter()
        for i in range(num_ops):
            res = engine.put(f"bench_key_{i}", f"payload_{i}_" + ("x" * 64))
            write_lats.append(res.latency_ms)
        write_sec = time.perf_counter() - t0

        read_lats = []
        t1 = time.perf_counter()
        for i in range(num_ops):
            _, _, lat = engine.get(f"bench_key_{i}")
            read_lats.append(lat)
        read_sec = time.perf_counter() - t1

        engine.close()
        return {
            "mode": fsync_mode,
            "write_ops_sec": round(num_ops / write_sec, 1),
            "write_p99_ms": round(percentile(write_lats, 99), 3),
            "read_ops_sec": round(num_ops / read_sec, 1),
            "read_p99_ms": round(percentile(read_lats, 99), 3),
        }


def main():
    results = [bench_mode("async", 2000), bench_mode("strict", 500)]
    md = [
        "# Bitcask Storage Engine Benchmarks",
        "",
        "| `fsync` Mode | Write Ops/sec | Write p99 (ms) | Read Ops/sec | Read p99 (ms) |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for r in results:
        md.append(
            f"| `{r['mode']}` | {r['write_ops_sec']} | {r['write_p99_ms']} | {r['read_ops_sec']} | {r['read_p99_ms']} |"
        )
    out_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "BENCHMARKS.md"))
    with open(out_path, "w") as f:
        f.write("\n".join(md) + "\n")
    print("\n".join(md))


if __name__ == "__main__":
    main()
