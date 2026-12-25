import React, { useEffect, useMemo, useState } from "react";
import {
  Activity,
  Database,
  HardDrive,
  Play,
  RefreshCw,
  Search,
  Server,
  ShieldAlert,
  Terminal,
  Trash2,
  Zap,
} from "lucide-react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";

const NODES = [
  { id: "node-1", url: "https://distributed-key-value-store-with-crash.onrender.com", ws: "wss://distributed-key-value-store-with-crash.onrender.com/ws" },
  { id: "node-2", url: "https://distributed-key-value-store-with-crash.onrender.com", ws: "wss://distributed-key-value-store-with-crash.onrender.com/ws" },
  { id: "node-3", url: "https://distributed-key-value-store-with-crash.onrender.com", ws: "wss://distributed-key-value-store-with-crash.onrender.com/ws" },
];

export default function App() {
  const [nodeMetrics, setNodeMetrics] = useState({});
  const [selectedNode, setSelectedNode] = useState("node-1");
  const [logs, setLogs] = useState([]);
  const [history, setHistory] = useState([]);

  // KV Explorer state
  const [kvKey, setKvKey] = useState("user:1001");
  const [kvValue, setKvValue] = useState('{"plan":"pro","region":"us-east"}');
  const [kvResult, setKvResult] = useState(null);
  const [keysList, setKeysList] = useState([]);
  const [searchTerm, setSearchTerm] = useState("");
  const [showTombstones, setShowTombstones] = useState(false);

  // WAL & Compaction state
  const [segments, setSegments] = useState([]);
  const [compactionDiff, setCompactionDiff] = useState(null);

  // Benchmark state
  const [benchOps, setBenchOps] = useState(1000);
  const [readRatio, setReadRatio] = useState(0.5);
  const [fsyncMode, setFsyncMode] = useState("async");
  const [benchRunning, setBenchRunning] = useState(false);
  const [benchResult, setBenchResult] = useState(null);

  const activeNodeObj = NODES.find((n) => n.id === selectedNode) || NODES[0];
  const leaderNode = useMemo(() => {
    for (const n of NODES) {
      if (nodeMetrics[n.id]?.role === "leader") return n;
    }
    return NODES[0];
  }, [nodeMetrics]);

  // WebSocket connections to all 3 nodes
  useEffect(() => {
    const sockets = NODES.map((n) => {
      const ws = new WebSocket(n.ws);
      ws.onmessage = (evt) => {
        try {
          const data = JSON.parse(evt.data);
          setNodeMetrics((prev) => ({ ...prev, [n.id]: data }));
          if (n.id === selectedNode && data.logs) {
            setLogs(data.logs);
          }
          if (n.id === leaderNode.id) {
            setHistory((prev) => {
              const next = [
                ...prev,
                {
                  time: new Date().toLocaleTimeString([], { hour12: false }),
                  ops: (data.puts_total || 0) + (data.gets_total || 0),
                  p50: data.p50_ms || 0,
                  p95: data.p95_ms || 0,
                  p99: data.p99_ms || 0,
                  diskKB: Math.round((data.disk_bytes || 0) / 1024),
                },
              ];
              return next.slice(-30);
            });
          }
        } catch {}
      };
      return ws;
    });
    return () => sockets.forEach((s) => s.close());
  }, [selectedNode, leaderNode.id]);

  const fetchKeysAndSegments = async () => {
    try {
      const [kRes, sRes] = await Promise.all([
        fetch(`${activeNodeObj.url}/admin/keys?include_tombstones=${showTombstones}`),
        fetch(`${activeNodeObj.url}/admin/segments`),
      ]);
      if (kRes.ok) {
        const kd = await kRes.json();
        setKeysList(kd.keys || []);
      }
      if (sRes.ok) {
        const sd = await sRes.json();
        setSegments(sd.segments || []);
      }
    } catch {}
  };

  useEffect(() => {
    fetchKeysAndSegments();
    const id = setInterval(fetchKeysAndSegments, 2500);
    return () => clearInterval(id);
  }, [selectedNode, showTombstones]);

  const handleKvOp = async (op) => {
    try {
      let res;
      if (op === "PUT") {
        res = await fetch(`${leaderNode.url}/kv/${encodeURIComponent(kvKey)}`, {
          method: "PUT",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ value: kvValue }),
        });
      } else if (op === "GET") {
        res = await fetch(`${activeNodeObj.url}/kv/${encodeURIComponent(kvKey)}`);
      } else {
        res = await fetch(`${leaderNode.url}/kv/${encodeURIComponent(kvKey)}`, {
          method: "DELETE",
        });
      }
      const data = await res.json();
      setKvResult({ op, ok: res.ok, ...data });
      fetchKeysAndSegments();
    } catch (e) {
      setKvResult({ op, ok: false, detail: e.message });
    }
  };

  const handleCrash = async (nodeUrl) => {
    await fetch(`${nodeUrl}/admin/crash`, { method: "POST" });
  };

  const handleRecover = async (nodeUrl) => {
    const res = await fetch(`${nodeUrl}/admin/recover`, { method: "POST" });
    const data = await res.json();
    setKvResult({ op: "RECOVER", ok: true, ...data });
    fetchKeysAndSegments();
  };

  const handleCompact = async () => {
    const res = await fetch(`${activeNodeObj.url}/admin/compact`, { method: "POST" });
    if (res.ok) {
      const data = await res.json();
      setCompactionDiff(data);
      fetchKeysAndSegments();
    }
  };

  const handleBenchmark = async () => {
    setBenchRunning(true);
    try {
      const res = await fetch(`${leaderNode.url}/admin/benchmark`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          total_ops: Number(benchOps),
          read_ratio: Number(readRatio),
          fsync_mode: fsyncMode,
        }),
      });
      if (res.ok) {
        setBenchResult(await res.json());
        fetchKeysAndSegments();
      }
    } finally {
      setBenchRunning(false);
    }
  };

  const filteredKeys = keysList.filter((k) =>
    k.key.toLowerCase().includes(searchTerm.toLowerCase())
  );

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 p-4 md:p-6 space-y-6">
      {/* Header */}
      <header className="flex flex-col md:flex-row md:items-center md:justify-between gap-4 border-b border-slate-800 pb-4">
        <div className="flex items-center gap-3">
          <div className="p-2.5 rounded-lg bg-emerald-500/10 border border-emerald-500/30 text-emerald-400">
            <Database className="w-6 h-6" />
          </div>
          <div>
            <h1 className="text-xl font-bold tracking-tight">
              Bitcask KV — Distributed Storage &amp; Chaos Console
            </h1>
            <p className="text-xs text-slate-400">
              Append-Only WAL • O(1) KeyDir • Raft-Lite 3-Node Failover • CRC32 Crash Recovery
            </p>
          </div>
        </div>
        <div className="flex items-center gap-2 text-xs">
          <span className="px-2.5 py-1 rounded-full bg-slate-900 border border-slate-700 text-slate-300">
            Inspecting:{" "}
            <select
              value={selectedNode}
              onChange={(e) => setSelectedNode(e.target.value)}
              className="bg-transparent font-semibold text-emerald-400 outline-none"
            >
              {NODES.map((n) => (
                <option key={n.id} value={n.id} className="bg-slate-900">
                  {n.id}
                </option>
              ))}
            </select>
          </span>
        </div>
      </header>

      {/* 1. Cluster Topology View */}
      <section className="grid grid-cols-1 md:grid-cols-3 gap-4">
        {NODES.map((n) => {
          const m = nodeMetrics[n.id] || {};
          const crashed = m.crashed;
          const isLeader = m.role === "leader";
          return (
            <div
              key={n.id}
              onClick={() => setSelectedNode(n.id)}
              className={`cursor-pointer rounded-xl border p-4 transition ${
                selectedNode === n.id
                  ? "border-emerald-500/60 bg-slate-900/90"
                  : "border-slate-800 bg-slate-900/50 hover:border-slate-700"
              }`}
            >
              <div className="flex items-center justify-between mb-3">
                <div className="flex items-center gap-2">
                  <Server className="w-4 h-4 text-slate-400" />
                  <span className="font-semibold font-mono">{n.id}</span>
                </div>
                <div className="flex items-center gap-2">
                  <span
                    className={`text-[11px] px-2 py-0.5 rounded-full font-medium uppercase ${
                      crashed
                        ? "bg-rose-500/20 text-rose-400 border border-rose-500/30"
                        : isLeader
                        ? "bg-amber-500/20 text-amber-300 border border-amber-500/30"
                        : "bg-sky-500/20 text-sky-300 border border-sky-500/30"
                    }`}
                  >
                    {crashed ? "Crashed" : m.role || "Connecting"}
                  </span>
                </div>
              </div>
              <div className="grid grid-cols-2 gap-2 text-xs text-slate-400 mb-4">
                <div>
                  Live Keys: <span className="text-slate-100 font-mono">{m.live_keys ?? 0}</span>
                </div>
                <div>
                  Disk: <span className="text-slate-100 font-mono">{((m.disk_bytes || 0) / 1024).toFixed(1)} KB</span>
                </div>
                <div>
                  WAL Seg: <span className="text-slate-100 font-mono">#{m.active_segment_id ?? 1}</span>
                </div>
                <div>
                  Term: <span className="text-slate-100 font-mono">{m.term ?? 1}</span>
                </div>
              </div>
              <div className="flex gap-2" onClick={(e) => e.stopPropagation()}>
                <button
                  onClick={() => handleCrash(n.url)}
                  disabled={crashed}
                  className="flex-1 flex items-center justify-center gap-1.5 py-1.5 rounded-lg text-xs font-medium bg-rose-500/15 text-rose-300 border border-rose-500/30 hover:bg-rose-500/25 disabled:opacity-40"
                >
                  <ShieldAlert className="w-3.5 h-3.5" /> Kill Node
                </button>
                <button
                  onClick={() => handleRecover(n.url)}
                  disabled={!crashed}
                  className="flex-1 flex items-center justify-center gap-1.5 py-1.5 rounded-lg text-xs font-medium bg-emerald-500/15 text-emerald-300 border border-emerald-500/30 hover:bg-emerald-500/25 disabled:opacity-40"
                >
                  <RefreshCw className="w-3.5 h-3.5" /> Recover
                </button>
              </div>
            </div>
          );
        })}
      </section>

      {/* 2. Interactive KV Explorer & 3. WAL Compaction Visualizer */}
      <section className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* KV Explorer */}
        <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-4">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold flex items-center gap-2">
              <Zap className="w-4 h-4 text-amber-400" /> Interactive Key-Value Explorer
            </h2>
            <label className="flex items-center gap-1.5 text-xs text-slate-400 cursor-pointer">
              <input
                type="checkbox"
                checked={showTombstones}
                onChange={(e) => setShowTombstones(e.target.checked)}
                className="rounded bg-slate-800 border-slate-700"
              />
              Show Tombstones
            </label>
          </div>

          <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
            <input
              value={kvKey}
              onChange={(e) => setKvKey(e.target.value)}
              placeholder="Key"
              className="px-3 py-2 rounded-lg bg-slate-950 border border-slate-800 text-xs font-mono focus:border-emerald-500 outline-none"
            />
            <input
              value={kvValue}
              onChange={(e) => setKvValue(e.target.value)}
              placeholder="Value"
              className="px-3 py-2 rounded-lg bg-slate-950 border border-slate-800 text-xs font-mono focus:border-emerald-500 outline-none"
            />
          </div>

          <div className="flex gap-2">
            <button
              onClick={() => handleKvOp("PUT")}
              className="px-3 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-500 text-xs font-semibold"
            >
              PUT
            </button>
            <button
              onClick={() => handleKvOp("GET")}
              className="px-3 py-1.5 rounded-lg bg-sky-600 hover:bg-sky-500 text-xs font-semibold"
            >
              GET
            </button>
            <button
              onClick={() => handleKvOp("DELETE")}
              className="px-3 py-1.5 rounded-lg bg-rose-600 hover:bg-rose-500 text-xs font-semibold flex items-center gap-1"
            >
              <Trash2 className="w-3.5 h-3.5" /> DELETE
            </button>
          </div>

          {kvResult && (
            <div className="p-3 rounded-lg bg-slate-950 border border-slate-800 text-xs font-mono space-y-1">
              <div className="flex justify-between">
                <span className={kvResult.ok ? "text-emerald-400" : "text-rose-400"}>
                  {kvResult.op} {kvResult.ok ? "OK" : "ERROR"}
                </span>
                {kvResult.latency_ms !== undefined && (
                  <span className="text-slate-400">{kvResult.latency_ms} ms</span>
                )}
              </div>
              {kvResult.file_id !== undefined && (
                <div className="text-slate-400">
                  Segment: #{kvResult.file_id} @ offset {kvResult.byte_offset} | CRC32: {kvResult.crc32}
                </div>
              )}
              {kvResult.value !== undefined && (
                <div className="text-slate-200 break-all">Value: {kvResult.value}</div>
              )}
              {kvResult.records_recovered !== undefined && (
                <div className="text-emerald-300">
                  Recovered {kvResult.records_recovered} records in {kvResult.duration_ms}ms
                </div>
              )}
            </div>
          )}

          <div className="flex items-center gap-2 bg-slate-950 border border-slate-800 rounded-lg px-3 py-1.5">
            <Search className="w-3.5 h-3.5 text-slate-500" />
            <input
              value={searchTerm}
              onChange={(e) => setSearchTerm(e.target.value)}
              placeholder="Search KeyDir..."
              className="w-full bg-transparent text-xs outline-none"
            />
          </div>

          <div className="max-h-48 overflow-y-auto border border-slate-800 rounded-lg">
            <table className="w-full text-left text-xs font-mono">
              <thead className="bg-slate-950 text-slate-400 sticky top-0">
                <tr>
                  <th className="p-2">Key</th>
                  <th className="p-2">Seg</th>
                  <th className="p-2">Offset</th>
                  <th className="p-2">CRC32</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {filteredKeys.slice(0, 50).map((k) => (
                  <tr key={k.key} className={k.tombstone ? "text-rose-400/80" : "text-slate-200"}>
                    <td className="p-2">{k.key} {k.tombstone ? "(tombstone)" : ""}</td>
                    <td className="p-2">#{k.file_id}</td>
                    <td className="p-2">{k.byte_offset}</td>
                    <td className="p-2 text-slate-400">{k.crc32}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        {/* WAL & Compaction Visualizer */}
        <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-4">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold flex items-center gap-2">
              <HardDrive className="w-4 h-4 text-sky-400" /> WAL Segments &amp; Compaction
            </h2>
            <button
              onClick={handleCompact}
              className="px-3 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-xs font-semibold"
            >
              Run Compaction
            </button>
          </div>

          {compactionDiff && (
            <div className="p-3 rounded-lg bg-indigo-950/40 border border-indigo-500/30 text-xs font-mono text-indigo-200">
              Merged {compactionDiff.segments_merged} segments • Reclaimed{" "}
              {compactionDiff.bytes_reclaimed} bytes in {compactionDiff.duration_ms}ms
            </div>
          )}

          <div className="space-y-3 max-h-72 overflow-y-auto pr-1">
            {segments.map((seg) => (
              <div key={seg.file_id} className="space-y-1 text-xs">
                <div className="flex justify-between font-mono">
                  <span className="text-slate-200">
                    {seg.filename} {seg.is_active && <span className="text-emerald-400">(active)</span>}
                  </span>
                  <span className="text-slate-400">
                    {seg.live_pct}% live ({(seg.total_bytes / 1024).toFixed(1)} KB)
                  </span>
                </div>
                <div className="h-2.5 w-full rounded-full bg-rose-500/30 overflow-hidden">
                  <div
                    className="h-full bg-emerald-500 transition-all"
                    style={{ width: `${seg.live_pct}%` }}
                  />
                </div>
              </div>
            ))}
            {segments.length === 0 && (
              <p className="text-xs text-slate-500">No WAL segments on disk yet.</p>
            )}
          </div>
        </div>
      </section>

      {/* 4. Load Generator & Live Recharts Graphs */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-4">
          <h2 className="text-sm font-semibold flex items-center gap-2">
            <Activity className="w-4 h-4 text-emerald-400" /> Load Generator &amp; Live Telemetry
          </h2>
          <div className="flex flex-wrap items-center gap-3 text-xs">
            <select
              value={benchOps}
              onChange={(e) => setBenchOps(e.target.value)}
              className="px-2.5 py-1.5 rounded-lg bg-slate-950 border border-slate-800"
            >
              <option value={1000}>1,000 ops</option>
              <option value={5000}>5,000 ops</option>
              <option value={10000}>10,000 ops</option>
            </select>
            <select
              value={readRatio}
              onChange={(e) => setReadRatio(e.target.value)}
              className="px-2.5 py-1.5 rounded-lg bg-slate-950 border border-slate-800"
            >
              <option value={0.0}>100% Write</option>
              <option value={0.5}>50% Read / 50% Write</option>
              <option value={0.8}>80% Read / 20% Write</option>
            </select>
            <select
              value={fsyncMode}
              onChange={(e) => setFsyncMode(e.target.value)}
              className="px-2.5 py-1.5 rounded-lg bg-slate-950 border border-slate-800"
            >
              <option value="async">Buffered Async</option>
              <option value="strict">Strict fsync</option>
            </select>
            <button
              onClick={handleBenchmark}
              disabled={benchRunning}
              className="flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-500 font-semibold disabled:opacity-50"
            >
              <Play className="w-3.5 h-3.5" /> {benchRunning ? "Running..." : "Run Workload"}
            </button>
          </div>
        </div>

        {benchResult && (
          <div className="grid grid-cols-2 md:grid-cols-5 gap-3 text-xs font-mono bg-slate-950 p-3 rounded-lg border border-slate-800">
            <div>Throughput: <span className="text-emerald-400">{benchResult.ops_per_sec} ops/s</span></div>
            <div>p50: <span className="text-slate-200">{benchResult.p50_ms} ms</span></div>
            <div>p95: <span className="text-amber-300">{benchResult.p95_ms} ms</span></div>
            <div>p99: <span className="text-rose-400">{benchResult.p99_ms} ms</span></div>
            <div>Duration: <span className="text-slate-200">{benchResult.duration_sec} s</span></div>
          </div>
        )}

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4 h-56">
          <div className="bg-slate-950/70 border border-slate-800 rounded-lg p-3">
            <div className="text-xs text-slate-400 mb-2">Latency Percentiles (p50 / p95 / p99 ms)</div>
            <ResponsiveContainer width="100%" height="85%">
              <LineChart data={history}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="time" stroke="#64748b" fontSize={10} />
                <YAxis stroke="#64748b" fontSize={10} />
                <Tooltip contentStyle={{ backgroundColor: "#0f172a", borderColor: "#334155", fontSize: 12 }} />
                <Line type="monotone" dataKey="p50" stroke="#10b981" dot={false} strokeWidth={2} />
                <Line type="monotone" dataKey="p95" stroke="#f59e0b" dot={false} strokeWidth={2} />
                <Line type="monotone" dataKey="p99" stroke="#f43f5e" dot={false} strokeWidth={2} />
              </LineChart>
            </ResponsiveContainer>
          </div>
          <div className="bg-slate-950/70 border border-slate-800 rounded-lg p-3">
            <div className="text-xs text-slate-400 mb-2">Storage Size Over Time (KB)</div>
            <ResponsiveContainer width="100%" height="85%">
              <AreaChart data={history}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="time" stroke="#64748b" fontSize={10} />
                <YAxis stroke="#64748b" fontSize={10} />
                <Tooltip contentStyle={{ backgroundColor: "#0f172a", borderColor: "#334155", fontSize: 12 }} />
                <Area type="monotone" dataKey="diskKB" stroke="#38bdf8" fill="#0284c7" fillOpacity={0.25} />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </div>
      </section>

      {/* 5. Live Engine Logs & Audit Stream */}
      <section className="rounded-xl border border-slate-800 bg-slate-950 p-4">
        <h2 className="text-sm font-semibold flex items-center gap-2 mb-3">
          <Terminal className="w-4 h-4 text-slate-400" /> Live Engine Logs &amp; Audit Stream ({selectedNode})
        </h2>
        <div className="h-44 overflow-y-auto font-mono text-xs space-y-1">
          {logs.map((l, idx) => (
            <div key={idx} className="flex gap-2">
              <span className="text-slate-500">[{l.ts}]</span>
              <span
                className={
                  l.level === "ERROR"
                    ? "text-rose-400"
                    : l.level === "WARN"
                    ? "text-amber-300"
                    : "text-emerald-400"
                }
              >
                {l.level}
              </span>
              <span className="text-slate-300">{l.message}</span>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}
