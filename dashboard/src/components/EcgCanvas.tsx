import React, { useEffect, useRef } from "react";

export interface MarkerPoint {
  index: number;
  label: string;
  confidence: number;
  flagged: boolean;
}

export interface TraceState {
  raw: number[];
  filtered: number[];
  sampleCounter: number;
  markers: MarkerPoint[];
  lastSnrDb: number;
  lastHrBpm: number | null;
  lastLabel: string;
  lastConf: number;
  flatline: boolean;
}

interface Props {
  traceRef: React.MutableRefObject<Record<string, TraceState>>;
  patientId: string;
  showRaw: boolean;
}

const MAX_POINTS = 1080; // 3 seconds @ 360 Hz

export const EcgCanvas: React.FC<Props> = ({ traceRef, patientId, showRaw }) => {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);

  useEffect(() => {
    let rafId = 0;

    const render = () => {
      const canvas = canvasRef.current;
      if (canvas) {
        const dpr = window.devicePixelRatio || 1;
        const rect = canvas.getBoundingClientRect();
        const w = Math.max(300, Math.floor(rect.width));
        const h = Math.max(220, Math.floor(rect.height));
        if (canvas.width !== w * dpr || canvas.height !== h * dpr) {
          canvas.width = w * dpr;
          canvas.height = h * dpr;
        }
        const ctx = canvas.getContext("2d");
        if (ctx) {
          ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
          ctx.fillStyle = "#050a11";
          ctx.fillRect(0, 0, w, h);

          // ECG calibration grid
          ctx.strokeStyle = "rgba(34, 211, 238, 0.08)";
          ctx.lineWidth = 1;
          for (let x = 0; x < w; x += 28) {
            ctx.beginPath();
            ctx.moveTo(x, 0);
            ctx.lineTo(x, h);
            ctx.stroke();
          }
          for (let y = 0; y < h; y += 28) {
            ctx.beginPath();
            ctx.moveTo(0, y);
            ctx.lineTo(w, y);
            ctx.stroke();
          }

          const state = traceRef.current[patientId];
          if (state && state.filtered.length > 1) {
            if (state.flatline || state.lastSnrDb < 6) {
              ctx.fillStyle = state.flatline
                ? "rgba(248, 113, 113, 0.09)"
                : "rgba(251, 191, 36, 0.07)";
              ctx.fillRect(0, 0, w, h);
            }

            const midY = h * 0.56;
            const scaleY = h * 0.28;
            const filtered = state.filtered;
            const raw = state.raw;
            const n = filtered.length;
            const startXOffset = Math.max(0, MAX_POINTS - n);

            const toX = (i: number) => ((startXOffset + i) / (MAX_POINTS - 1)) * w;
            const toY = (v: number) => midY - Math.max(-2.2, Math.min(2.2, v)) * scaleY;

            // Optional raw trace overlay (highlights causal bandpass/notch denoising)
            if (showRaw && raw.length === n) {
              ctx.strokeStyle = "rgba(138, 160, 194, 0.38)";
              ctx.lineWidth = 1.1;
              ctx.beginPath();
              for (let i = 0; i < n; i++) {
                const x = toX(i);
                const y = toY(raw[i]);
                if (i === 0) ctx.moveTo(x, y);
                else ctx.lineTo(x, y);
              }
              ctx.stroke();
            }

            // Primary filtered ECG trace
            ctx.strokeStyle = state.flatline ? "#f87171" : "#34d399";
            ctx.lineWidth = 2;
            ctx.shadowColor = state.flatline
              ? "rgba(248,113,113,0.45)"
              : "rgba(52,211,153,0.4)";
            ctx.shadowBlur = 6;
            ctx.beginPath();
            for (let i = 0; i < n; i++) {
              const x = toX(i);
              const y = toY(filtered[i]);
              if (i === 0) ctx.moveTo(x, y);
              else ctx.lineTo(x, y);
            }
            ctx.stroke();
            ctx.shadowBlur = 0;

            // Beat classification markers
            const baseIdx = state.sampleCounter - n;
            ctx.font = "700 11px ui-monospace, SFMono-Regular, monospace";
            for (const m of state.markers) {
              const local = m.index - baseIdx;
              if (local < 0 || local >= n) continue;
              const x = toX(local);
              const y = Math.max(22, toY(filtered[local]) - 14);
              const color =
                m.label === "V"
                  ? "#f87171"
                  : m.flagged || m.label === "Q" || m.label === "S"
                  ? "#fbbf24"
                  : "#22d3ee";
              ctx.fillStyle = color;
              ctx.beginPath();
              ctx.arc(x, toY(filtered[local]), 4, 0, Math.PI * 2);
              ctx.fill();
              ctx.fillText(m.label, x - 4, y);
            }
          } else {
            ctx.fillStyle = "#8aa0c2";
            ctx.font = "13px ui-monospace, SFMono-Regular, monospace";
            ctx.fillText(`Waiting for live stream on ${patientId}...`, 24, h / 2);
          }
        }
      }
      rafId = requestAnimationFrame(render);
    };

    rafId = requestAnimationFrame(render);
    return () => cancelAnimationFrame(rafId);
  }, [traceRef, patientId, showRaw]);

  return (
    <div className="canvas-wrap">
      <canvas ref={canvasRef} className="ecg-canvas" />
    </div>
  );
};
