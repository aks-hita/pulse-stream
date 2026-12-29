"""Stateful ECG stream processor:
- Event-time watermark check (late/corrupt packets -> ecg.dlq)
- Causal streaming bandpass + 60 Hz notch filtering (sosfilt with persistent zi)
- Signal Quality Index (SNR + flatline detector) for uncertainty gating
- Streaming R-peak detection + sliding-window beat segmentation
- ONNX Runtime 1D-CNN inference (with deterministic DSP heuristic fallback)
- Deduplicated clinical alert rules + per-stage latency telemetry
"""

from __future__ import annotations

import json
import logging
import math
import os
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field

import numpy as np
from confluent_kafka import Consumer, Producer

from common.config import Settings
from common.dsp import (
    StreamingEcgFilter,
    StreamingRPeakDetector,
    detect_flatline,
    estimate_snr_db,
    normalize_beat_window,
)
from common.schemas import BEAT_CLASSES, compute_percentiles

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [processor] %(levelname)s %(message)s",
)
log = logging.getLogger("processor")

BEAT_WINDOW = 250  # ~0.69s @ 360 Hz (90 samples before R-peak, 160 after)
PRE_R = 90
POST_R = BEAT_WINDOW - PRE_R


def softmax(logits: np.ndarray) -> np.ndarray:
    shifted = logits - np.max(logits)
    exps = np.exp(shifted)
    return exps / (np.sum(exps) + 1e-9)


def shannon_confidence(probs: np.ndarray) -> float:
    """Normalized inverse Shannon entropy in [0, 1] (echoes AccessiCaption confidence gate)."""
    entropy = -float(np.sum(probs * np.log(np.clip(probs, 1e-9, 1.0))))
    max_entropy = math.log(max(2, len(probs)))
    return float(np.clip(1.0 - (entropy / max_entropy), 0.0, 1.0))


class BeatClassifier:
    """ONNX Runtime beat classifier with graceful heuristic fallback."""

    def __init__(self, model_path: str) -> None:
        self.session = None
        self.input_name = ""
        self.backend = "heuristic-dsp"
        if model_path and os.path.exists(model_path):
            try:
                import onnxruntime as ort

                opts = ort.SessionOptions()
                opts.intra_op_num_threads = 1
                self.session = ort.InferenceSession(
                    model_path, sess_options=opts, providers=["CPUExecutionProvider"]
                )
                self.input_name = self.session.get_inputs()[0].name
                self.backend = "onnx-1d-cnn"
                log.info("Loaded ONNX model from %s", model_path)
            except Exception as exc:
                log.warning("Failed to load ONNX model (%s); falling back to heuristic.", exc)
        else:
            log.info(
                "No ONNX model found at %s; using morphological DSP fallback. "
                "Run `make data && make train` to plug in the MIT-BIH 1D-CNN.",
                model_path,
            )

    def predict(
        self, window: np.ndarray, rr_ms: float | None, prev_rr_ms: float | None
    ) -> tuple[str, float]:
        norm = normalize_beat_window(window)

        if self.session is not None:
            x = norm.reshape(1, 1, BEAT_WINDOW).astype(np.float32)
            logits = self.session.run(None, {self.input_name: x})[0][0]
            probs = softmax(logits.astype(np.float64))
            idx = int(np.argmax(probs))
            return BEAT_CLASSES[idx], shannon_confidence(probs)

        # Lightweight morphological + RR-interval heuristic fallback:
        # PVCs (V) exhibit wide QRS energy & discordant negative T-wave.
        qrs_region = norm[PRE_R - 20 : PRE_R + 22]
        qrs_width = int(np.sum(np.abs(qrs_region) > 0.85))
        t_region = norm[PRE_R + 45 : PRE_R + 115]
        t_min = float(np.min(t_region)) if t_region.size else 0.0
        t_mean = float(np.mean(t_region)) if t_region.size else 0.0
        premature = (
            rr_ms is not None and prev_rr_ms is not None and rr_ms < 0.82 * prev_rr_ms
        )

        if qrs_width >= 15 and (t_min < -0.65 or t_mean < -0.15):
            return "V", 0.89
        if premature and qrs_width < 15:
            return "S", 0.76
        return "N", 0.91


@dataclass
class PatientState:
    patient_id: str
    fs: int
    filt: StreamingEcgFilter = field(init=False)
    detector: StreamingRPeakDetector = field(init=False)
    ring: deque[float] = field(default_factory=lambda: deque(maxlen=4096))
    ring_start_idx: int = 0
    total_samples: int = 0
    pending_peaks: deque[int] = field(default_factory=deque)
    last_r_peak_idx: int | None = None
    last_rr_ms: float | None = None
    prev_rr_ms: float | None = None
    watermark_ms: float = 0.0
    pvc_times_sec: deque[float] = field(default_factory=deque)
    last_alert_ts: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.filt = StreamingEcgFilter(fs=self.fs)
        self.detector = StreamingRPeakDetector(fs=self.fs)

    def append_filtered(self, filtered: np.ndarray) -> None:
        for v in filtered:
            self.ring.append(float(v))
        self.total_samples += len(filtered)
        self.ring_start_idx = self.total_samples - len(self.ring)

    def extract_window(self, peak_idx: int) -> np.ndarray | None:
        start = peak_idx - PRE_R
        end = peak_idx + POST_R
        if end > self.total_samples:
            return None  # Wait for future samples inside the causal sliding buffer
        if start < self.ring_start_idx:
            return np.zeros(BEAT_WINDOW, dtype=np.float32)
        arr = list(self.ring)
        local_start = start - self.ring_start_idx
        local_end = end - self.ring_start_idx
        return np.asarray(arr[local_start:local_end], dtype=np.float32)


def main() -> None:
    settings = Settings()
    classifier = BeatClassifier(settings.model_path)

    cons_cfg = settings.kafka_client_config()
    cons_cfg.update(
        {
            "group.id": settings.processor_consumer_group,
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
            "queued.max.messages.kbytes": 32768,
        }
    )
    consumer = Consumer(cons_cfg)
    consumer.subscribe([settings.topic_raw])

    prod_cfg = settings.kafka_client_config()
    prod_cfg.update({"linger.ms": 5, "batch.num.messages": 64})
    producer = Producer(prod_cfg)

    patients: dict[str, PatientState] = {}
    stop = False

    def handle_stop(signum: int, _frame: object) -> None:
        nonlocal stop
        log.info("Received signal %s, shutting down processor...", signum)
        stop = True

    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    # Rolling telemetry window (1 s reporting cadence)
    broker_waits: list[float] = []
    dsp_times: list[float] = []
    infer_times: list[float] = []
    e2e_times: list[float] = []
    chunks_count = 0
    beats_count = 0
    dlq_count = 0
    alerts_count = 0
    snr_samples: list[float] = []
    last_report = time.perf_counter()

    def send_dlq(reason: str, raw_bytes: bytes, meta: dict | None = None) -> None:
        nonlocal dlq_count
        dlq_count += 1
        doc = {
            "reason": reason,
            "ts_ms": round(time.time() * 1000.0, 3),
            "meta": meta or {},
            "payload_preview": raw_bytes[:256].decode("utf-8", errors="replace"),
        }
        producer.produce(settings.topic_dlq, value=json.dumps(doc).encode("utf-8"))

    def maybe_emit_alert(
        pstate: PatientState,
        alert_type: str,
        severity: str,
        message: str,
        snr_db: float,
        now_sec: float,
        event_ts_ms: float,
    ) -> None:
        nonlocal alerts_count
        last = pstate.last_alert_ts.get(alert_type, 0.0)
        if now_sec - last < settings.alert_cooldown_sec:
            return
        pstate.last_alert_ts[alert_type] = now_sec
        alerts_count += 1
        alert = {
            "id": f"{pstate.patient_id}-{alert_type}-{int(now_sec * 1000)}",
            "patient_id": pstate.patient_id,
            "type": alert_type,
            "severity": severity,
            "message": message,
            "snr_db": round(snr_db, 2),
            "event_ts_ms": round(event_ts_ms, 3),
            "emitted_ts_ms": round(time.time() * 1000.0, 3),
        }
        producer.produce(
            settings.topic_alerts,
            key=pstate.patient_id.encode("utf-8"),
            value=json.dumps(alert).encode("utf-8"),
        )

    log.info(
        "Processor started (backend=%s, lateness=%sms, snr_min=%sdB)",
        classifier.backend,
        settings.allowed_lateness_ms,
        settings.snr_min_db,
    )

    try:
        while not stop:
            msg = consumer.poll(0.1)
            now_perf = time.perf_counter()

            if msg is not None:
                if msg.error():
                    log.warning("Consumer error: %s", msg.error())
                    continue

                recv_ms = time.time() * 1000.0
                try:
                    data = json.loads(msg.value().decode("utf-8"))
                    pid = str(data["patient_id"])
                    fs = int(data.get("fs", settings.sample_rate))
                    event_ts_ms = float(data["event_ts_ms"])
                    ingest_ts_ms = float(data.get("ingest_ts_ms", event_ts_ms))
                    raw_arr = np.asarray(data["samples"], dtype=np.float32)
                except Exception as exc:
                    send_dlq(f"schema_error:{exc}", msg.value())
                    continue

                pstate = patients.get(pid)
                if pstate is None:
                    pstate = PatientState(patient_id=pid, fs=fs)
                    patients[pid] = pstate

                # Event-time watermark check for out-of-order / late packets
                if event_ts_ms > pstate.watermark_ms:
                    pstate.watermark_ms = event_ts_ms
                lateness_ms = pstate.watermark_ms - event_ts_ms
                if lateness_ms > settings.allowed_lateness_ms:
                    send_dlq(
                        "late_event",
                        msg.value(),
                        {"patient_id": pid, "lateness_ms": round(lateness_ms, 2)},
                    )
                    continue

                broker_wait_ms = max(0.0, recv_ms - ingest_ts_ms)
                t_dsp0 = time.perf_counter()

                flatline = detect_flatline(raw_arr)
                filtered = pstate.filt.process(raw_arr)
                snr_db = estimate_snr_db(raw_arr, filtered)
                snr_samples.append(snr_db)

                chunk_start_global = pstate.total_samples
                pstate.append_filtered(filtered)
                new_peaks = pstate.detector.push_chunk(filtered) if not flatline else []
                for pk in new_peaks:
                    pstate.pending_peaks.append(pk)

                dsp_ms = (time.perf_counter() - t_dsp0) * 1000.0
                now_sec = time.time()

                if flatline:
                    maybe_emit_alert(
                        pstate,
                        "LEAD_OFF",
                        "CRITICAL",
                        f"Sensor flatline / detached lead detected on {pid}.",
                        snr_db,
                        now_sec,
                        event_ts_ms,
                    )
                elif snr_db < settings.snr_min_db:
                    maybe_emit_alert(
                        pstate,
                        "LOW_SNR",
                        "WARN",
                        f"High noise artifact on {pid} (SNR {snr_db:.1f} dB < {settings.snr_min_db:.1f} dB); suppressing beat alerts.",
                        snr_db,
                        now_sec,
                        event_ts_ms,
                    )

                beat_events = []
                t_inf0 = time.perf_counter()
                while pstate.pending_peaks:
                    pk_idx = pstate.pending_peaks[0]
                    win = pstate.extract_window(pk_idx)
                    if win is None:
                        break  # Need more samples for full causal window
                    pstate.pending_peaks.popleft()

                    rr_ms = None
                    hr_bpm = None
                    if pstate.last_r_peak_idx is not None:
                        delta = pk_idx - pstate.last_r_peak_idx
                        if delta > 0:
                            rr_ms = round((delta / float(pstate.fs)) * 1000.0, 1)
                            hr_bpm = round(60000.0 / rr_ms, 1)

                    label, conf = classifier.predict(win, rr_ms, pstate.last_rr_ms)
                    flagged = snr_db < settings.snr_min_db or conf < 0.65
                    reason = (
                        "low_snr_artifact"
                        if snr_db < settings.snr_min_db
                        else ("low_confidence" if conf < 0.65 else "ok")
                    )

                    pstate.prev_rr_ms = pstate.last_rr_ms
                    pstate.last_rr_ms = rr_ms
                    pstate.last_r_peak_idx = pk_idx
                    beats_count += 1

                    # Keep relative offset within recent stream for chart marker placement
                    rel_offset = pk_idx - chunk_start_global
                    beat_events.append(
                        {
                            "global_idx": pk_idx,
                            "rel_offset": rel_offset,
                            "label": "Q" if flagged and snr_db < settings.snr_min_db else label,
                            "confidence": round(conf, 3),
                            "rr_ms": rr_ms,
                            "heart_rate_bpm": hr_bpm,
                            "flagged_uncertain": flagged,
                            "reason": reason,
                            "backend": classifier.backend,
                        }
                    )

                    # Sliding-window clinical alert rule: N PVCs within W seconds
                    if not flagged and label == "V":
                        pstate.pvc_times_sec.append(now_sec)
                        while (
                            pstate.pvc_times_sec
                            and now_sec - pstate.pvc_times_sec[0] > settings.alert_pvc_window_sec
                        ):
                            pstate.pvc_times_sec.popleft()
                        if len(pstate.pvc_times_sec) >= settings.alert_pvc_threshold:
                            maybe_emit_alert(
                                pstate,
                                "PVC_BURST",
                                "CRITICAL",
                                f"Detected {len(pstate.pvc_times_sec)} PVCs in {settings.alert_pvc_window_sec:.0f}s on {pid} (conf {conf:.2f}).",
                                snr_db,
                                now_sec,
                                event_ts_ms,
                            )

                infer_ms = (time.perf_counter() - t_inf0) * 1000.0
                proc_done_ms = time.time() * 1000.0
                e2e_ms = max(0.0, proc_done_ms - ingest_ts_ms)

                broker_waits.append(broker_wait_ms)
                dsp_times.append(dsp_ms)
                infer_times.append(infer_ms)
                e2e_times.append(e2e_ms)
                chunks_count += 1

                out_msg = {
                    "patient_id": pid,
                    "seq": data.get("seq", 0),
                    "fs": fs,
                    "event_ts_ms": event_ts_ms,
                    "processed_ts_ms": round(proc_done_ms, 3),
                    "snr_db": round(snr_db, 2),
                    "flatline": flatline,
                    "raw": [round(float(x), 4) for x in raw_arr],
                    "filtered": [round(float(x), 4) for x in filtered],
                    "beats": beat_events,
                    "stage_ms": {
                        "broker_wait": round(broker_wait_ms, 3),
                        "dsp": round(dsp_ms, 3),
                        "infer": round(infer_ms, 3),
                        "e2e": round(e2e_ms, 3),
                    },
                }
                producer.produce(
                    settings.topic_beats,
                    key=pid.encode("utf-8"),
                    value=json.dumps(out_msg).encode("utf-8"),
                )
                producer.poll(0)

            # Publish 1 Hz system telemetry snapshot
            if now_perf - last_report >= 1.0:
                elapsed = max(1e-3, now_perf - last_report)
                snapshot = {
                    "ts_ms": round(time.time() * 1000.0, 3),
                    "backend": classifier.backend,
                    "active_patients": len(patients),
                    "chunks_per_sec": round(chunks_count / elapsed, 2),
                    "beats_per_sec": round(beats_count / elapsed, 2),
                    "dlq_count": dlq_count,
                    "alerts_total": alerts_count,
                    "avg_snr_db": round(float(np.mean(snr_samples)), 2) if snr_samples else 0.0,
                    "latency_ms": {
                        "broker_wait": compute_percentiles(broker_waits),
                        "dsp": compute_percentiles(dsp_times),
                        "infer": compute_percentiles(infer_times),
                        "e2e": compute_percentiles(e2e_times),
                    },
                }
                producer.produce(
                    settings.topic_telemetry,
                    value=json.dumps(snapshot).encode("utf-8"),
                )
                producer.poll(0)

                broker_waits.clear()
                dsp_times.clear()
                infer_times.clear()
                e2e_times.clear()
                snr_samples.clear()
                chunks_count = 0
                beats_count = 0
                last_report = now_perf
    finally:
        consumer.close()
        producer.flush(5.0)
        log.info("Processor stopped cleanly.")
        sys.exit(0)


if __name__ == "__main__":
    main()
