"""
Pure-library Kafka client helpers for flink-tools-for-agents.

Thin facade over the implementations in ``tools.kafka.cm_lib`` so consumers
(``table_cleanup.py``, ``drop_tables_manifest.py``, ``register_schema.py``)
have a stable import surface. No CLI surface; import from other modules.
"""

from __future__ import annotations

from tools.kafka.cm_lib.config import get_kafka_client_config, resolve_kafka_security
from tools.kafka.cm_lib.kafka_cluster_admin import (
    INTERNAL_TOPIC_NAMES,
    delete_topic,
    ensure_topic_exists,
    get_default_replication_factor,
    is_internal_topic,
    list_topics,
)

__all__ = [
    "INTERNAL_TOPIC_NAMES",
    "get_kafka_client_config",
    "resolve_kafka_security",
    "delete_topic",
    "ensure_topic_exists",
    "get_default_replication_factor",
    "is_internal_topic",
    "list_topics",
]
