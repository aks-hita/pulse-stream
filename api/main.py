"""FastAPI WebSocket gateway, live control API, and Prometheus /metrics exporter."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from typing import Any

from confluent_kafka import Consumer, Producer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from prometheus_client import Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

from common.config import Settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [api] %(levelname)s %(message)s",
)
log = logging.getLogger("api")

settings = Settings()

# Prometheus metrics
E2E_LATENCY = Histogram(
    "pulsestream_e2e_latency_ms",
    "End-to-end chunk latency from producer ingest to processor output (ms)",
    buckets=(1, 2, 5, 10, 20, 35, 50, 75, 100, 200, 500, 1000),
)
DSP_LATENCY = Histogram(
    "pulsestream_dsp_latency_ms",
    "Causal DSP filter + R-peak detection latency (ms)",
    buckets=(0.2, 0.5, 1, 2, 5, 10, 25, 50),
)
INFER_LATENCY = Histogram(
    "pulsestream_infer_latency_ms",
    "Beat classification inference latency per chunk (ms)",
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 25, 50),
)
CHUNKS_TOTAL = Counter("pulsestream_chunks_total", "Total processed ECG chunks received")
ALERTS_TOTAL = Counter("pulsestream_alerts_total", "Total clinical/SQI alerts received", ["type"])
DLQ_GAUGE = Gauge("pulsestream_dlq_total", "Processor dead-letter queue count (late/corrupt)")
SNR_GAUGE = Gauge("pulsestream_avg_snr_db", "Rolling average ECG signal-to-noise ratio (dB)")
THROUGHPUT_GAUGE = Gauge("pulsestream_chunks_per_sec", "Live processed chunks per second")
WS_CLIENTS_GAUGE = Gauge("pulsestream_ws_clients", "Connected dashboard WebSocket clients")


class ControlRequest(BaseModel):
    speed: float = Field(default=1.0, ge=0.25, le=100.0)
    noise_snr_db: float | None = Field(default=None, ge=-5.0, le=40.0)
    powerline_hum: bool = False
    baseline_wander: bool = False
    drop_rate: float = Field(default=0.0, ge=0.0, le=0.8)
    out_of_order_rate: float = Field(default=0.0, ge=0.0, le=0.8)
    lead_off: bool = False
    invert_polarity: bool = False
    inject_pvc_burst: bool = False
    target_patient: str = "all"


class StreamHub:
    """Bridges blocking confluent-kafka consumer thread into asyncio WebSocket clients."""

    def __init__(self) -> None:
        self.clients: set[WebSocket] = set()
        self.recent_alerts: deque[dict[str, Any]] = deque(maxlen=50)
        self.acked_ids: set[str] = set()
        self.latest_telemetry: dict[str, Any] = {}
        self.current_control: dict[str, Any] = ControlRequest().model_dump()
        self._pending: deque[dict[str, Any]] = deque(maxlen=400)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._producer: Producer | None = None

    def start(self) -> None:
        self._producer = Producer(settings.kafka_client_config())
        self._thread = threading.Thread(target=self._consume_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)
        if self._producer is not None:
            self._producer.flush(2.0)

    def publish_control(self, cmd: dict[str, Any]) -> None:
        self.current_control = {**cmd, "inject_pvc_burst": False}
        if self._producer is not None:
            self._producer.produce(
                settings.topic_control,
                value=json.dumps(cmd).encode("utf-8"),
            )
            self._producer.poll(0)

    def ack_alert(self, alert_id: str) -> None:
        with self._lock:
            self.acked_ids.add(alert_id)
            for item in self.recent_alerts:
                if item.get("id") == alert_id:
                    item["acked"] = True

    def drain_batch(self) -> list[dict[str, Any]]:
        with self._lock:
            if not self._pending:
                return []
            batch = list(self._pending)
            self._pending.clear()
            return batch

    def _consume_loop(self) -> None:
        cfg = settings.kafka_client_config()
        cfg.update(
            {
                "group.id": settings.api_consumer_group,
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            }
        )
        consumer = Consumer(cfg)
        consumer.subscribe([settings.topic_beats, settings.topic_alerts, settings.topic_telemetry])
        log.info("API consumer subscribed to beats/alerts/telemetry topics.")
        try:
            while not self._stop.is_set():
                msg = consumer.poll(0.1)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("Kafka consume error: %s", msg.error())
                    continue
                topic = msg.topic()
                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                except Exception:
                    continue

                if topic == settings.topic_beats:
                    CHUNKS_TOTAL.inc()
                    stage = payload.get("stage_ms") or {}
                    if "e2e" in stage:
                        E2E_LATENCY.observe(float(stage["e2e"]))
                    if "dsp" in stage:
                        DSP_LATENCY.observe(float(stage["dsp"]))
                    if "infer" in stage:
                        INFER_LATENCY.observe(float(stage["infer"]))
                    with self._lock:
                        self._pending.append({"kind": "beat_chunk", "data": payload})

                elif topic == settings.topic_alerts:
                    atype = str(payload.get("type", "UNKNOWN"))
                    ALERTS_TOTAL.labels(type=atype).inc()
                    payload["acked"] = payload.get("id") in self.acked_ids
                    with self._lock:
                        self.recent_alerts.appendleft(payload)
                        self._pending.append({"kind": "alert", "data": payload})

                elif topic == settings.topic_telemetry:
                    DLQ_GAUGE.set(float(payload.get("dlq_count", 0)))
                    SNR_GAUGE.set(float(payload.get("avg_snr_db", 0.0)))
                    THROUGHPUT_GAUGE.set(float(payload.get("chunks_per_sec", 0.0)))
                    with self._lock:
                        self.latest_telemetry = payload
                        self._pending.append({"kind": "telemetry", "data": payload})
        finally:
            consumer.close()


hub = StreamHub()


async def broadcaster_loop() -> None:
    """Micro-batch stream frames every 40 ms (~25 Hz) so browsers stay smooth at 60 FPS."""
    while True:
        await asyncio.sleep(0.04)
        batch = hub.drain_batch()
        if not batch or not hub.clients:
            continue
        frame = json.dumps({"kind": "batch", "items": batch, "ts_ms": round(time.time() * 1000.0, 2)})
        dead: list[WebSocket] = []
        for ws in list(hub.clients):
            try:
                await ws.send_text(frame)
            except Exception:
                dead.append(ws)
        for ws in dead:
            hub.clients.discard(ws)
        WS_CLIENTS_GAUGE.set(len(hub.clients))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    hub.start()
    task = asyncio.create_task(broadcaster_loop())
    try:
        yield
    finally:
        task.cancel()
        hub.stop()


app = FastAPI(title="PulseStream API", version="1.0.0", lifespan=lifespan)

origins = [o.strip() for o in settings.cors_origins.split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins or ["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "broker": settings.kafka_bootstrap_servers,
        "ws_clients": len(hub.clients),
        "has_telemetry": bool(hub.latest_telemetry),
    }


@app.get("/metrics", response_class=PlainTextResponse)
async def metrics() -> PlainTextResponse:
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type="text/plain; version=0.0.4")


@app.get("/api/snapshot")
async def snapshot() -> dict[str, Any]:
    return {
        "telemetry": hub.latest_telemetry,
        "alerts": list(hub.recent_alerts)[:25],
        "control": hub.current_control,
    }


@app.post("/api/control")
async def update_control(cmd: ControlRequest) -> dict[str, Any]:
    payload = cmd.model_dump()
    hub.publish_control(payload)
    return {"ok": True, "control": payload}


@app.post("/api/alerts/{alert_id}/ack")
async def ack_alert(alert_id: str) -> dict[str, Any]:
    hub.ack_alert(alert_id)
    return {"ok": True, "id": alert_id}


@app.websocket("/ws/stream")
async def ws_stream(ws: WebSocket) -> None:
    await ws.accept()
    hub.clients.add(ws)
    WS_CLIENTS_GAUGE.set(len(hub.clients))
    try:
        # Send immediate bootstrap state so UI renders right away
        init_payload = {
            "kind": "init",
            "alerts": list(hub.recent_alerts)[:25],
            "telemetry": hub.latest_telemetry,
            "control": hub.current_control,
        }
        await ws.send_text(json.dumps(init_payload))
        while True:
            # Keep socket alive and ignore unexpected client pings
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        hub.clients.discard(ws)
        WS_CLIENTS_GAUGE.set(len(hub.clients))
