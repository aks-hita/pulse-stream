from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw not in (None, "") else default


def _env_list(name: str, default: list[str]) -> list[str]:
    raw = os.getenv(name)
    if not raw:
        return default
    return [item.strip() for item in raw.split(",") if item.strip()]


@dataclass(frozen=True)
class Settings:
    # Broker
    kafka_bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    )
    kafka_security_protocol: str = field(
        default_factory=lambda: os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    )
    kafka_sasl_mechanism: str = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_MECHANISM", "")
    )
    kafka_sasl_username: str = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_USERNAME", "")
    )
    kafka_sasl_password: str = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_PASSWORD", "")
    )
    kafka_ssl_cafile: str = field(
        default_factory=lambda: os.getenv("KAFKA_SSL_CAFILE", "")
    )

    # Topics
    topic_raw: str = field(default_factory=lambda: os.getenv("TOPIC_RAW", "ecg.raw"))
    topic_beats: str = field(default_factory=lambda: os.getenv("TOPIC_BEATS", "ecg.beats"))
    topic_alerts: str = field(default_factory=lambda: os.getenv("TOPIC_ALERTS", "ecg.alerts"))
    topic_telemetry: str = field(
        default_factory=lambda: os.getenv("TOPIC_TELEMETRY", "ecg.telemetry")
    )
    topic_dlq: str = field(default_factory=lambda: os.getenv("TOPIC_DLQ", "ecg.dlq"))
    topic_control: str = field(default_factory=lambda: os.getenv("TOPIC_CONTROL", "ecg.control"))

    # Signal / Producer
    sample_rate: int = field(default_factory=lambda: _env_int("ECG_SAMPLE_RATE", 360))
    producer_patients: list[str] = field(
        default_factory=lambda: _env_list("PRODUCER_PATIENTS", ["p01", "p02", "p03"])
    )
    producer_speed: float = field(default_factory=lambda: _env_float("PRODUCER_SPEED", 1.0))
    producer_chunk_samples: int = field(
        default_factory=lambda: _env_int("PRODUCER_CHUNK_SAMPLES", 18)
    )
    producer_data_path: str = field(
        default_factory=lambda: os.getenv("PRODUCER_DATA_PATH", "")
    )

    # Processor
    model_path: str = field(default_factory=lambda: os.getenv("MODEL_PATH", "/models/ecg_cnn.onnx"))
    allowed_lateness_ms: float = field(
        default_factory=lambda: _env_float("ALLOWED_LATENESS_MS", 500.0)
    )
    snr_min_db: float = field(default_factory=lambda: _env_float("SNR_MIN_DB", 6.0))
    alert_pvc_window_sec: float = field(
        default_factory=lambda: _env_float("ALERT_PVC_WINDOW_SEC", 5.0)
    )
    alert_pvc_threshold: int = field(
        default_factory=lambda: _env_int("ALERT_PVC_THRESHOLD", 3)
    )
    alert_cooldown_sec: float = field(
        default_factory=lambda: _env_float("ALERT_COOLDOWN_SEC", 4.0)
    )
    processor_consumer_group: str = field(
        default_factory=lambda: os.getenv(
            "PROCESSOR_CONSUMER_GROUP", "pulsestream-processor-v1"
        )
    )
    processor_max_queue: int = field(
        default_factory=lambda: _env_int("PROCESSOR_MAX_QUEUE", 2000)
    )

    # API
    api_consumer_group: str = field(
        default_factory=lambda: os.getenv("API_CONSUMER_GROUP", "pulsestream-api-v1")
    )
    api_host: str = field(default_factory=lambda: os.getenv("API_HOST", "0.0.0.0"))
    api_port: int = field(default_factory=lambda: _env_int("API_PORT", 8000))
    cors_origins: str = field(default_factory=lambda: os.getenv("CORS_ORIGINS", "*"))

    def kafka_client_config(self) -> dict[str, str]:
        """Build confluent-kafka config dict supporting Redpanda PLAINTEXT or Aiven SASL_SSL."""
        cfg: dict[str, str] = {
            "bootstrap.servers": self.kafka_bootstrap_servers,
            "security.protocol": self.kafka_security_protocol,
        }
        if self.kafka_security_protocol.upper().startswith("SASL"):
            cfg["sasl.mechanism"] = self.kafka_sasl_mechanism or "SCRAM-SHA-256"
            cfg["sasl.username"] = self.kafka_sasl_username
            cfg["sasl.password"] = self.kafka_sasl_password
        if self.kafka_ssl_cafile:
            cfg["ssl.ca.location"] = self.kafka_ssl_cafile
        return cfg
