import { useCallback, useEffect, useRef, useState } from "react";
import { getJSON, WS_BASE } from "./api.js";
import StatTile from "./components/StatTile.jsx";
import ThroughputChart from "./components/ThroughputChart.jsx";
import StatusChart from "./components/StatusChart.jsx";
import WorkersTable from "./components/WorkersTable.jsx";
import DatasetsTable from "./components/DatasetsTable.jsx";
import UploadPanel from "./components/UploadPanel.jsx";

const MAX_POINTS = 40;

export default function App() {
  const [stats, setStats] = useState(null);
  const [connected, setConnected] = useState(false);
  const [throughput, setThroughput] = useState([]);
  const [datasets, setDatasets] = useState([]);

  const prevRef = useRef({ total: null, ts: null });

  // Live stats via WebSocket, with auto-reconnect.
  useEffect(() => {
    let ws;
    let stop = false;
    let retry;

    function connect() {
      ws = new WebSocket(`${WS_BASE}/ws/stats`);
      ws.onopen = () => setConnected(true);
      ws.onclose = () => {
        setConnected(false);
        if (!stop) retry = setTimeout(connect, 2000);
      };
      ws.onerror = () => ws.close();
      ws.onmessage = (evt) => {
        const s = JSON.parse(evt.data);
        setStats(s);

        // Derive throughput (records/sec) from the running total.
        const now = Date.now();
        const prev = prevRef.current;
        if (prev.total !== null) {
          const dt = (now - prev.ts) / 1000;
          const rps = dt > 0 ? Math.max(0, (s.records_processed_total - prev.total) / dt) : 0;
          const t = new Date(now).toLocaleTimeString([], {
            hour: "2-digit", minute: "2-digit", second: "2-digit",
          });
          setThroughput((pts) => [...pts, { t, rps }].slice(-MAX_POINTS));
        }
        prevRef.current = { total: s.records_processed_total, ts: now };
      };
    }
    connect();
    return () => { stop = true; clearTimeout(retry); ws && ws.close(); };
  }, []);

  const refreshDatasets = useCallback(async () => {
    try {
      setDatasets(await getJSON("/datasets?limit=12"));
    } catch { /* transient */ }
  }, []);

  useEffect(() => {
    refreshDatasets();
    const id = setInterval(refreshDatasets, 3000);
    return () => clearInterval(id);
  }, [refreshDatasets]);

  const s = stats || {};
  return (
    <div className="app">
      <div className="topbar">
        <div className="brand">
          <div className="logo" />
          <div>
            <h1>DataFlowX</h1>
            <p className="sub">Distributed Data Processing — live monitoring</p>
          </div>
        </div>
        <span className="conn">
          <span className={`dot ${connected ? "live" : "down"}`} />
          {connected ? "Live" : "Reconnecting…"}
        </span>
      </div>

      <div className="tiles">
        <StatTile label="Active Workers" value={s.active_workers ?? "—"} accent="var(--series-2)" />
        <StatTile label="Queue Backlog" value={s.queue_backlog ?? "—"} accent="var(--series-1)" />
        <StatTile label="Failed Jobs" value={s.failed_jobs ?? "—"} accent="var(--st-critical)" />
        <StatTile label="Retries" value={s.total_retries ?? "—"} accent="var(--st-serious)" />
        <StatTile label="Records Processed" value={(s.records_processed_total ?? 0).toLocaleString()} accent="var(--st-good)" />
        <StatTile label="Avg Worker CPU" value={s.avg_cpu_percent ?? "—"} suffix="%" accent="var(--st-warning)" />
      </div>

      <div className="grid2">
        <div className="panel">
          <h2>Throughput</h2>
          <p className="hint">Records written per second (live)</p>
          <ThroughputChart data={throughput} />
        </div>
        <div className="panel">
          <h2>Datasets by Status</h2>
          <p className="hint">Lifecycle state across all uploads</p>
          <StatusChart datasets={s.datasets} />
        </div>
      </div>

      <div className="panel">
        <h2>Upload a dataset</h2>
        <p className="hint">CSV or JSON — it will be queued and picked up by a worker.</p>
        <UploadPanel onUploaded={refreshDatasets} />
      </div>

      <div className="grid2">
        <div className="panel">
          <h2>Active Workers</h2>
          <p className="hint">Live telemetry from Redis heartbeats</p>
          <WorkersTable workers={s.workers} />
        </div>
        <div className="panel">
          <h2>Recent Datasets</h2>
          <p className="hint">Most recent uploads and their processing result</p>
          <DatasetsTable datasets={datasets} />
        </div>
      </div>

      <p className="footnote">
        DataFlowX · API on :8000 · Grafana on :3000 · Kafka UI on :8080
      </p>
    </div>
  );
}
