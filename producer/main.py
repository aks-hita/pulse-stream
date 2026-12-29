"""Multi-patient ECG stream producer with live control & Module 6 fault injection."""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import sys
import threading
import time
from dataclasses import dataclass

import numpy as np
from confluent_kafka import Consumer, KafkaException, Producer

from common.config import Settings
from common.schemas import ControlCommand
from common.synth_ecg import SyntheticPatientStream

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [producer] %(levelname)s %(message)s",
)
log = logging.getLogger("producer")


@dataclass
class NpzPatientStream:
    """Looping replay stream backed by a prepared MIT-BIH .npz file."""

    patient_id: str
    signal: np.ndarray
    fs: int
    cursor: int = 0
    _rng: random.Random = random.Random(7)

    def trigger_pvc_burst(self, count: int = 5) -> None:
        # Real replay leaves recorded morphology intact; handled at chaos layer
        _ = count

    def next_chunk(
        self,
        chunk_samples: int,
        noise_snr_db: float | None = None,
        powerline_hum: bool = False,
        baseline_wander: bool = False,
        lead_off: bool = False,
        invert_polarity: bool = False,
    ) -> tuple[np.ndarray, list[str]]:
        out = np.empty(chunk_samples, dtype=np.float32)
        filled = 0
        n = len(self.signal)
        while filled < chunk_samples:
            take = min(chunk_samples - filled, n - self.cursor)
            out[filled : filled + take] = self.signal[self.cursor : self.cursor + take]
            self.cursor = (self.cursor + take) % n
            filled += take

        t = (np.arange(chunk_samples, dtype=np.float32) + self.cursor) / float(self.fs)
        if lead_off:
            return np.random.normal(0.0, 0.004, size=chunk_samples).astype(np.float32), []
        if invert_polarity:
            out = -out
        if baseline_wander:
            out = out + 0.35 * np.sin(2.0 * np.pi * 0.25 * t).astype(np.float32)
        if powerline_hum:
            out = out + 0.28 * np.sin(2.0 * np.pi * 60.0 * t).astype(np.float32)
        if noise_snr_db is not None:
            sig_power = float(np.mean(np.square(out))) + 1e-6
            noise_std = float(np.sqrt(sig_power / (10.0 ** (noise_snr_db / 10.0))))
            out = out + np.random.normal(0.0, noise_std, size=chunk_samples).astype(np.float32)
        return out, []


def build_streams(settings: Settings) -> dict[str, SyntheticPatientStream | NpzPatientStream]:
    streams: dict[str, SyntheticPatientStream | NpzPatientStream] = {}
    if settings.producer_data_path and os.path.exists(settings.producer_data_path):
        log.info("Loading MIT-BIH replay dataset from %s", settings.producer_data_path)
        data = np.load(settings.producer_data_path)
        keys = [k for k in data.files if k.startswith("rec_")]
        for idx, pid in enumerate(settings.producer_patients):
            if keys:
                rec_key = keys[idx % len(keys)]
                sig = data[rec_key].astype(np.float32)
                streams[pid] = NpzPatientStream(
                    patient_id=pid,
                    signal=sig,
                    fs=settings.sample_rate,
                    cursor=(idx * 3600) % max(1, len(sig)),
                )
        if streams:
            return streams

    log.info("Using built-in synthetic ECG streams for patients=%s", settings.producer_patients)
    base_profiles = [
        (72.0, 0.05, 0.03),  # Occasional ectopy
        (84.0, 0.14, 0.04),  # Frequent PVCs (exercises alert pipeline)
        (64.0, 0.02, 0.02),  # Mostly normal sinus
    ]
    for idx, pid in enumerate(settings.producer_patients):
        hr, pvc_p, sve_p = base_profiles[idx % len(base_profiles)]
        streams[pid] = SyntheticPatientStream(
            patient_id=pid,
            fs=settings.sample_rate,
            base_hr_bpm=hr,
            pvc_prob=pvc_p,
            sve_prob=sve_p,
            seed=100 + idx,
        )
    return streams


def control_listener(
    settings: Settings,
    state: ControlCommand,
    lock: threading.Lock,
    streams: dict[str, SyntheticPatientStream | NpzPatientStream],
    stop_event: threading.Event,
) -> None:
    cfg = settings.kafka_client_config()
    cfg.update(
        {
            "group.id": "pulsestream-producer-control",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )
    consumer = Consumer(cfg)
    consumer.subscribe([settings.topic_control])
    log.info("Listening for live control commands on %s", settings.topic_control)
    try:
        while not stop_event.is_set():
            msg = consumer.poll(0.25)
            if msg is None:
                continue
            if msg.error():
                log.warning("Control consumer error: %s", msg.error())
                continue
            try:
                payload = json.loads(msg.value().decode("utf-8"))
                with lock:
                    for key in (
                        "speed",
                        "noise_snr_db",
                        "powerline_hum",
                        "baseline_wander",
                        "drop_rate",
                        "out_of_order_rate",
                        "lead_off",
                        "invert_polarity",
                        "target_patient",
                    ):
                        if key in payload:
                            setattr(state, key, payload[key])
                    state.speed = max(0.25, min(100.0, float(state.speed)))
                    state.drop_rate = max(0.0, min(0.8, float(state.drop_rate)))
                    state.out_of_order_rate = max(0.0, min(0.8, float(state.out_of_order_rate)))

                    if payload.get("inject_pvc_burst"):
                        target = payload.get("target_patient", "all")
                        for pid, stream in streams.items():
                            if target in ("all", pid):
                                stream.trigger_pvc_burst(5)
                log.info("Updated control state: %s", payload)
            except Exception as exc:
                log.warning("Invalid control command: %s", exc)
    finally:
        consumer.close()


def main() -> None:
    settings = Settings()
    streams = build_streams(settings)
    state = ControlCommand(speed=settings.producer_speed)
    lock = threading.Lock()
    stop_event = threading.Event()

    def handle_stop(signum: int, _frame: object) -> None:
        log.info("Received signal %s, shutting down producer...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    ctrl_thread = threading.Thread(
        target=control_listener,
        args=(settings, state, lock, streams, stop_event),
        daemon=True,
    )
    ctrl_thread.start()

    prod_cfg = settings.kafka_client_config()
    prod_cfg.update(
        {
            "linger.ms": 5,
            "batch.num.messages": 64,
            "queue.buffering.max.messages": 50000,
        }
    )
    producer = Producer(prod_cfg)

    seq: dict[str, int] = {pid: 0 for pid in streams}
    chunk_n = settings.producer_chunk_samples
    base_interval_sec = chunk_n / float(settings.sample_rate)
    rng = random.Random(2026)

    log.info(
        "Streaming %d patients to %s (chunk=%d samples, fs=%d Hz, speed=%.1fx)",
        len(streams),
        settings.topic_raw,
        chunk_n,
        settings.sample_rate,
        state.speed,
    )

    next_tick = time.perf_counter()
    emitted = 0
    last_log = time.perf_counter()

    try:
        while not stop_event.is_set():
            with lock:
                speed = state.speed
                noise_snr_db = state.noise_snr_db
                hum = state.powerline_hum
                wander = state.baseline_wander
                drop_rate = state.drop_rate
                ooo_rate = state.out_of_order_rate
                lead_off = state.lead_off
                invert = state.invert_polarity
                target = state.target_patient

            now_ms = time.time() * 1000.0
            for pid, stream in streams.items():
                apply_fault = target in ("all", pid)
                samples, _ = stream.next_chunk(
                    chunk_samples=chunk_n,
                    noise_snr_db=noise_snr_db if apply_fault else None,
                    powerline_hum=hum if apply_fault else False,
                    baseline_wander=wander if apply_fault else False,
                    lead_off=lead_off if apply_fault else False,
                    invert_polarity=invert if apply_fault else False,
                )

                if apply_fault and drop_rate > 0.0 and rng.random() < drop_rate:
                    seq[pid] += 1
                    continue

                event_ts_ms = now_ms
                if apply_fault and ooo_rate > 0.0 and rng.random() < ooo_rate:
                    # Simulate severe out-of-order late arrival beyond watermark
                    event_ts_ms -= rng.uniform(250.0, 1200.0)

                payload = {
                    "patient_id": pid,
                    "seq": seq[pid],
                    "fs": settings.sample_rate,
                    "event_ts_ms": round(event_ts_ms, 3),
                    "ingest_ts_ms": round(now_ms, 3),
                    "samples": [round(float(x), 5) for x in samples],
                }
                seq[pid] += 1

                try:
                    producer.produce(
                        settings.topic_raw,
                        key=pid.encode("utf-8"),
                        value=json.dumps(payload).encode("utf-8"),
                    )
                    emitted += 1
                except BufferError:
                    producer.poll(0.05)
                except KafkaException as exc:
                    log.warning("Kafka produce error: %s", exc)

            producer.poll(0)

            now_perf = time.perf_counter()
            if now_perf - last_log >= 10.0:
                log.info("Emitted %d chunks in last %.1fs (speed=%.1fx)", emitted, now_perf - last_log, speed)
                emitted = 0
                last_log = now_perf

            interval = base_interval_sec / max(0.25, speed)
            next_tick += interval
            sleep_for = next_tick - time.perf_counter()
            if sleep_for > 0:
                time.sleep(sleep_for)
            elif sleep_for < -0.5:
                next_tick = time.perf_counter()
    finally:
        producer.flush(5.0)
        log.info("Producer stopped cleanly.")
        sys.exit(0)


if __name__ == "__main__":
    main()
