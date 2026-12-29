import React, { useCallback, useEffect, useRef, useState } from "react";
import { AlertFeed } from "./components/AlertFeed";
import { EcgCanvas, TraceState } from "./components/EcgCanvas";
import { TelemetryBar } from "./components/TelemetryBar";
import { AlertItem, BeatChunk, ControlState, TelemetrySnapshot } from "./types";

const MAX_POINTS = 1080;
const PATIENTS = ["p01", "p02", "p03"];

const DEFAULT_CONTROL: ControlState = {
  speed: 1,
  noise_snr_db: null,
  powerline_hum: false,
  baseline_wander: false,
  drop_rate: 0,
  out_of_order_rate: 0,
  lead_off: false,
  invert_polarity: false,
  target_patient: "all",
};

export default function App() {
  const [connected, setConnected] = useState(false);
  const [selectedPatient, setSelectedPatient] = useState("p01");
  const [showRaw, setShowRaw] = useState(true);
  const [telemetry, setTelemetry] = useState<TelemetrySnapshot | null>(null);
  const [alerts, setAlerts] = useState<AlertItem[]>([]);
  const [control, setControl] = useState<ControlState>(DEFAULT_CONTROL);
  const [metaTick, setMetaTick] = useState(0);

  const traceRef = useRef<Record<string, TraceState>>({});

  const ingestChunk = useCallback((chunk: BeatChunk) => {
    const pid = chunk.patient_id;
    let st = traceRef.current[pid];
    if (!st) {
      st = {
        raw: [],
        filtered: [],
        sampleCounter: 0,
        markers: [],
        lastSnrDb: chunk.snr_db,
        lastHrBpm: null,
        lastLabel: "N",
        lastConf: 1,
        flatline: false,
      };
      traceRef.current[pid] = st;
    }

    const chunkStart = st.sampleCounter;
    for (let i = 0; i < chunk.filtered.length; i++) {
      st.filtered.push(chunk.filtered[i]);
      st.raw.push(chunk.raw[i] ?? chunk.filtered[i]);
    }
    st.sampleCounter += chunk.filtered.length;

    if (st.filtered.length > MAX_POINTS) {
      const drop = st.filtered.length - MAX_POINTS;
      st.filtered.splice(0, drop);
      st.raw.splice(0, drop);
    }

    st.lastSnrDb = chunk.snr_db;
    st.flatline = chunk.flatline;

    for (const b of chunk.beats || []) {
      const markerIdx = chunkStart + b.rel_offset;
      st.markers.push({
        index: markerIdx,
        label: b.label,
        confidence: b.confidence,
        flagged: b.flagged_uncertain,
      });
      if (b.heart_rate_bpm) st.lastHrBpm = b.heart_rate_bpm;
      st.lastLabel = b.label;
      st.lastConf = b.confidence;
    }

    const minKeep = st.sampleCounter - MAX_POINTS;
    if (st.markers.length > 40) {
      st.markers = st.markers.filter((m) => m.index >= minKeep);
    }
  }, []);

  useEffect(() => {
    let ws: WebSocket | null = null;
    let retryTimer = 0;
    let alive = true;

    const connect = () => {
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      const url = `${proto}//${window.location.host}/ws/stream`;
      ws = new WebSocket(url);

      ws.onopen = () => setConnected(true);
      ws.onclose = () => {
        setConnected(false);
        if (alive) retryTimer = window.setTimeout(connect, 1500);
      };
      ws.onerror = () => ws?.close();

      ws.onmessage = (evt) => {
        try {
          const msg = JSON.parse(evt.data);
          if (msg.kind === "init") {
            if (msg.telemetry) setTelemetry(msg.telemetry);
            if (Array.isArray(msg.alerts)) setAlerts(msg.alerts);
            if (msg.control) setControl((prev) => ({ ...prev, ...msg.control }));
          } else if (msg.kind === "batch" && Array.isArray(msg.items)) {
            for (const item of msg.items) {
              if (item.kind === "beat_chunk") {
                ingestChunk(item.data as BeatChunk);
              } else if (item.kind === "telemetry") {
                setTelemetry(item.data as TelemetrySnapshot);
              } else if (item.kind === "alert") {
                const a = item.data as AlertItem;
                setAlerts((prev) => [a, ...prev.filter((x) => x.id !== a.id)].slice(0, 30));
              }
            }
          }
        } catch {
          // ignore malformed frames
        }
      };
    };

    connect();
    const uiTimer = window.setInterval(() => setMetaTick((t) => t + 1), 350);

    return () => {
      alive = false;
      window.clearTimeout(retryTimer);
      window.clearInterval(uiTimer);
      ws?.close();
    };
  }, [ingestChunk]);

  const sendControl = async (patch: Partial<ControlState>) => {
    const next = { ...control, ...patch };
    setControl({ ...next, inject_pvc_burst: false });
    await fetch("/api/control", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(next),
    });
  };

  const handleAck = async (id: string) => {
    await fetch(`/api/alerts/${encodeURIComponent(id)}/ack`, { method: "POST" });
    setAlerts((prev) => prev.map((a) => (a.id === id ? { ...a, acked: true } : a)));
  };

  void metaTick;
  const activeTrace = traceRef.current[selectedPatient];

  return (
    <div className="app">
      <header className="header">
        <div className="brand">
          <div>
            <h1>PulseStream · Real-Time ECG Anomaly Pipeline</h1>
            <p className="subtitle">
              Redpanda (Kafka API) → Causal DSP (`sosfilt`) → ONNX/Heuristic Classifier → WebSocket Telemetry
            </p>
          </div>
        </div>
        <div className="status-row">
          <span className="pill">
            <span className={`dot ${connected ? "ok" : "err"}`} />
            {connected ? "WS LIVE" : "RECONNECTING"}
          </span>
          <a className="pill" href="/metrics" target="_blank" rel="noreferrer" style={{ color: "var(--muted)", textDecoration: "none" }}>
            /metrics
          </a>
        </div>
      </header>

      <TelemetryBar telemetry={telemetry} />

      <div className="main-grid">
        <section className="panel">
          <div className="panel-header">
            <h2 className="panel-title">Live Oscilloscope (360 Hz · 3 s Window)</h2>
            <div className="patient-tabs">
              {PATIENTS.map((pid) => (
                <button
                  key={pid}
                  className={`tab-btn ${selectedPatient === pid ? "active" : ""}`}
                  onClick={() => setSelectedPatient(pid)}
                >
                  {pid.toUpperCase()}
                </button>
              ))}
              <button className={`tab-btn ${showRaw ? "active" : ""}`} onClick={() => setShowRaw((v) => !v)}>
                {showRaw ? "RAW+DSP" : "DSP ONLY"}
              </button>
            </div>
          </div>

          <EcgCanvas traceRef={traceRef} patientId={selectedPatient} showRaw={showRaw} />

          <div className="canvas-meta">
            <span>
              HR: <strong>{activeTrace?.lastHrBpm ? `${activeTrace.lastHrBpm.toFixed(0)} BPM` : "—"}</strong>
            </span>
            <span>
              Last Beat: <strong>{activeTrace?.lastLabel ?? "—"}</strong> (conf{" "}
              {activeTrace ? activeTrace.lastConf.toFixed(2) : "—"})
            </span>
            <span>
              SNR: <strong>{activeTrace ? `${activeTrace.lastSnrDb.toFixed(1)} dB` : "—"}</strong>
            </span>
            <span>
              Lead: <strong>{activeTrace?.flatline ? "DETACHED" : "OK"}</strong>
            </span>
          </div>

          <div className="legend">
            <span><i className="swatch" style={{ background: "#34d399" }} />Filtered ECG</span>
            <span><i className="swatch" style={{ background: "rgba(138,160,194,0.6)" }} />Raw Input</span>
            <span><i className="swatch" style={{ background: "#22d3ee" }} />N (Normal)</span>
            <span><i className="swatch" style={{ background: "#fbbf24" }} />S / Q (Uncertain / Artifact)</span>
            <span><i className="swatch" style={{ background: "#f87171" }} />V (PVC Anomaly)</span>
          </div>
        </section>

        <aside className="sidebar">
          <section className="panel">
            <div className="panel-header">
              <h2 className="panel-title">Module 6 · Chaos & Fault Controls</h2>
              <button className="btn ghost" onClick={() => sendControl(DEFAULT_CONTROL)}>
                Reset
              </button>
            </div>

            <div className="control-row">
              <div className="control-inline">
                <span>Replay Speed</span>
                <strong style={{ fontFamily: "var(--mono)" }}>{control.speed.toFixed(1)}x</strong>
              </div>
              <input
                type="range"
                min={1}
                max={30}
                step={1}
                value={control.speed}
                onChange={(e) => sendControl({ speed: Number(e.target.value) })}
              />
            </div>

            <div className="control-row">
              <div className="control-inline">
                <span>Noise Injection (SNR)</span>
                <strong style={{ fontFamily: "var(--mono)" }}>
                  {control.noise_snr_db === null ? "Off" : `${control.noise_snr_db} dB`}
                </strong>
              </div>
              <input
                type="range"
                min={-2}
                max={24}
                step={2}
                value={control.noise_snr_db ?? 24}
                onChange={(e) => {
                  const v = Number(e.target.value);
                  sendControl({ noise_snr_db: v >= 24 ? null : v });
                }}
              />
            </div>

            <div className="control-row">
              <div className="control-inline">
                <span>Out-of-Order Packets</span>
                <strong style={{ fontFamily: "var(--mono)" }}>{Math.round(control.out_of_order_rate * 100)}%</strong>
              </div>
              <input
                type="range"
                min={0}
                max={50}
                step={5}
                value={Math.round(control.out_of_order_rate * 100)}
                onChange={(e) => sendControl({ out_of_order_rate: Number(e.target.value) / 100 })}
              />
            </div>

            <div className="toggle-grid">
              <button
                className={`btn ${control.powerline_hum ? "active" : ""}`}
                onClick={() => sendControl({ powerline_hum: !control.powerline_hum })}
              >
                60 Hz Hum
              </button>
              <button
                className={`btn ${control.baseline_wander ? "active" : ""}`}
                onClick={() => sendControl({ baseline_wander: !control.baseline_wander })}
              >
                Baseline Wander
              </button>
              <button
                className={`btn ${control.invert_polarity ? "active" : ""}`}
                onClick={() => sendControl({ invert_polarity: !control.invert_polarity })}
              >
                Invert Polarity
              </button>
              <button
                className={`btn ${control.lead_off ? "active" : ""}`}
                onClick={() => sendControl({ lead_off: !control.lead_off })}
              >
                Lead-Off Flatline
              </button>
              <button
                className="btn danger"
                style={{ gridColumn: "1 / -1" }}
                onClick={() => sendControl({ inject_pvc_burst: true })}
              >
                Inject PVC Burst (5 beats)
              </button>
            </div>
          </section>

          <section className="panel">
            <div className="panel-header">
              <h2 className="panel-title">Live Alerts ({alerts.filter((a) => !a.acked).length})</h2>
            </div>
            <AlertFeed alerts={alerts} onAck={handleAck} />
          </section>
        </aside>
      </div>
    </div>
  );
}
