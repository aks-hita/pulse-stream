export interface BeatEvent {
  global_idx: number;
  rel_offset: number;
  label: "N" | "S" | "V" | "F" | "Q" | string;
  confidence: number;
  rr_ms: number | null;
  heart_rate_bpm: number | null;
  flagged_uncertain: boolean;
  reason: string;
  backend: string;
}

export interface BeatChunk {
  patient_id: string;
  seq: number;
  fs: number;
  event_ts_ms: number;
  processed_ts_ms: number;
  snr_db: number;
  flatline: boolean;
  raw: number[];
  filtered: number[];
  beats: BeatEvent[];
  stage_ms: {
    broker_wait: number;
    dsp: number;
    infer: number;
    e2e: number;
  };
}

export interface AlertItem {
  id: string;
  patient_id: string;
  type: string;
  severity: "CRITICAL" | "WARN" | string;
  message: string;
  snr_db: number;
  event_ts_ms: number;
  emitted_ts_ms: number;
  acked?: boolean;
}

export interface PercentileStats {
  p50: number;
  p95: number;
  p99: number;
  max: number;
}

export interface TelemetrySnapshot {
  ts_ms: number;
  backend: string;
  active_patients: number;
  chunks_per_sec: number;
  beats_per_sec: number;
  dlq_count: number;
  alerts_total: number;
  avg_snr_db: number;
  latency_ms: {
    broker_wait: PercentileStats;
    dsp: PercentileStats;
    infer: PercentileStats;
    e2e: PercentileStats;
  };
}

export interface ControlState {
  speed: number;
  noise_snr_db: number | null;
  powerline_hum: boolean;
  baseline_wander: boolean;
  drop_rate: number;
  out_of_order_rate: number;
  lead_off: boolean;
  invert_polarity: boolean;
  inject_pvc_burst?: boolean;
  target_patient: string;
}
