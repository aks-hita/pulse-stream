import React from "react";
import { TelemetrySnapshot } from "../types";

interface Props {
  telemetry: TelemetrySnapshot | null;
}

export const TelemetryBar: React.FC<Props> = ({ telemetry }) => {
  const e2e = telemetry?.latency_ms?.e2e;
  const dsp = telemetry?.latency_ms?.dsp;
  const inf = telemetry?.latency_ms?.infer;
  const snr = telemetry?.avg_snr_db ?? 0;

  return (
    <section className="telemetry-grid">
      <div className="metric-card">
        <div className="metric-label">E2E Latency (p95)</div>
        <div className="metric-value" style={{ color: (e2e?.p95 ?? 0) > 100 ? "var(--amber)" : "var(--cyan)" }}>
          {e2e ? `${e2e.p95.toFixed(1)} ms` : "—"}
        </div>
        <div className="metric-sub">
          p50 {e2e?.p50.toFixed(1) ?? "0"} · p99 {e2e?.p99.toFixed(1) ?? "0"}
        </div>
      </div>

      <div className="metric-card">
        <div className="metric-label">DSP + Infer (p95)</div>
        <div className="metric-value">
          {dsp && inf ? `${(dsp.p95 + inf.p95).toFixed(2)} ms` : "—"}
        </div>
        <div className="metric-sub">
          dsp {dsp?.p95.toFixed(2) ?? "0"} · infer {inf?.p95.toFixed(2) ?? "0"}
        </div>
      </div>

      <div className="metric-card">
        <div className="metric-label">Throughput</div>
        <div className="metric-value">
          {telemetry ? `${telemetry.chunks_per_sec.toFixed(1)} ch/s` : "—"}
        </div>
        <div className="metric-sub">
          {telemetry ? `${telemetry.beats_per_sec.toFixed(1)} beats/s · ${telemetry.active_patients} pts` : "waiting"}
        </div>
      </div>

      <div className="metric-card">
        <div className="metric-label">Avg Signal SNR</div>
        <div
          className="metric-value"
          style={{ color: snr < 6 ? "var(--red)" : snr < 12 ? "var(--amber)" : "var(--green)" }}
        >
          {telemetry ? `${snr.toFixed(1)} dB` : "—"}
        </div>
        <div className="metric-sub">{snr < 6 ? "artifact gate active" : "signal clean"}</div>
      </div>

      <div className="metric-card">
        <div className="metric-label">DLQ (Late/Bad)</div>
        <div className="metric-value" style={{ color: (telemetry?.dlq_count ?? 0) > 0 ? "var(--amber)" : "var(--text)" }}>
          {telemetry ? telemetry.dlq_count : "—"}
        </div>
        <div className="metric-sub">watermark 500 ms</div>
      </div>

      <div className="metric-card">
        <div className="metric-label">Classifier</div>
        <div className="metric-value" style={{ fontSize: "0.95rem", marginTop: 8 }}>
          {telemetry?.backend ?? "—"}
        </div>
        <div className="metric-sub">alerts total: {telemetry?.alerts_total ?? 0}</div>
      </div>
    </section>
  );
};
