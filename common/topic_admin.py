"""Create Kafka topics on managed brokers (e.g., Aiven Free Kafka) without Docker/rpk."""

from __future__ import annotations

from confluent_kafka.admin import AdminClient, NewTopic

from common.config import Settings


def ensure_topics(settings: Settings, num_partitions: int = 1, replication_factor: int = 1) -> list[str]:
    """Ensure all PulseStream topics exist. Returns status strings per topic."""
    admin = AdminClient(settings.kafka_client_config())
    meta = admin.list_topics(timeout=10.0)
    existing = set(meta.topics.keys())

    desired = [
        settings.topic_raw,
        settings.topic_beats,
        settings.topic_alerts,
        settings.topic_telemetry,
        settings.topic_dlq,
        settings.topic_control,
    ]
    to_create = [
        NewTopic(t, num_partitions=num_partitions, replication_factor=replication_factor)
        for t in desired
        if t not in existing
    ]

    statuses: list[str] = [f"{t}: exists" for t in desired if t in existing]
    if not to_create:
        return statuses

    futures = admin.create_topics(to_create)
    for topic, fut in futures.items():
        try:
            fut.result()
            statuses.append(f"{topic}: created")
        except Exception as exc:
            statuses.append(f"{topic}: {exc}")
    return statuses


if __name__ == "__main__":
    cfg = Settings()
    for line in ensure_topics(cfg):
        print(line)
