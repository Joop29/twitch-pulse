"""Create the Kafka topics the pipeline needs (safe to run repeatedly)."""

from __future__ import annotations

import logging
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings

log = logging.getLogger(__name__)

SEVEN_DAYS_MS = str(7 * 24 * 60 * 60 * 1000)
ONE_HOUR_MS = str(60 * 60 * 1000)


def ensure_topics(settings: Settings, attempts: int = 10, delay: float = 3.0) -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    topics = [
        # 3 partitions so several consumers in the group can share the load.
        NewTopic(
            settings.snapshots_topic,
            num_partitions=3,
            replication_factor=1,
            config={"retention.ms": SEVEN_DAYS_MS},
        ),
        NewTopic(settings.poll_runs_topic, num_partitions=1, replication_factor=1),
        NewTopic(settings.dlq_topic, num_partitions=1, replication_factor=1),
        # Control messages (e.g. "refresh now" from the dashboard); only recent ones matter.
        NewTopic(
            settings.commands_topic,
            num_partitions=1,
            replication_factor=1,
            config={"retention.ms": ONE_HOUR_MS},
        ),
    ]

    for attempt in range(1, attempts + 1):
        failures = []
        for name, future in admin.create_topics(topics, request_timeout=10).items():
            try:
                future.result()
                log.info("created topic %s", name)
            except KafkaException as exc:
                err = exc.args[0]
                if err.code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    failures.append(f"{name}: {err}")
        if not failures:
            return
        log.warning("topic creation attempt %d/%d failed: %s", attempt, attempts, failures)
        time.sleep(delay)

    raise RuntimeError(f"could not create Kafka topics: {failures}")
