import React from "react";
import { AlertItem } from "../types";

interface Props {
  alerts: AlertItem[];
  onAck: (id: string) => void;
}

export const AlertFeed: React.FC<Props> = ({ alerts, onAck }) => {
  if (!alerts.length) {
    return (
      <div className="empty">
        No active alerts yet. Trigger a PVC burst or inject noise below to verify live detection.
      </div>
    );
  }

  return (
    <div className="alert-list">
      {alerts.map((a) => {
        const isCrit = a.severity === "CRITICAL";
        return (
          <div
            key={a.id}
            className={`alert-item ${isCrit ? "critical" : ""} ${a.acked ? "acked" : ""}`}
          >
            <div className="alert-top">
              <span className={isCrit ? "badge-crit" : "badge-warn"}>
                {a.severity} · {a.type}
              </span>
              <span>
                {a.patient_id} · SNR {a.snr_db.toFixed(1)} dB
              </span>
            </div>
            <div>{a.message}</div>
            {!a.acked && (
              <div style={{ marginTop: 6, textAlign: "right" }}>
                <button className="btn ghost" onClick={() => onAck(a.id)}>
                  Acknowledge
                </button>
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
};
