"""Schema Registry management helpers for the kafka domain: client creation,
subject lifecycle, and error classification.

Schema conversion (schema dict → columns) and YAML rendering live in the shared
``tools.schema_registry`` module — import those from there, never from this
module, so every domain sees the same behaviour.

Credentials are always resolved from environment variables, never hardcoded.
"""

from __future__ import annotations

import json
import os
from typing import Any

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError

from .config import get_schema_registry_config

_SR_SUBJECT_NOT_FOUND = 40401
_SR_INCOMPATIBLE = 40901


def create_schema_registry_client() -> SchemaRegistryClient:
    """Create and configure Schema Registry client."""
    conf = get_schema_registry_config()

    print("=== Schema Registry Configuration ===")
    print(f"URL: {conf['url']}")
    # Read from env at call-time instead of using cached module-level constant
    auth_user = os.getenv("SCHEMA_REGISTRY_API_KEY", "")
    print(f"Auth enabled: {bool(auth_user)}")
    print("====================================")

    return SchemaRegistryClient(conf)


def delete_subject(sr_client: SchemaRegistryClient, subject: str) -> None:
    """Soft-delete then permanently delete all versions of *subject*.

    Silently ignores subjects that do not exist (error code 40401).
    """
    try:
        sr_client.delete_subject(subject, permanent=False)
        sr_client.delete_subject(subject, permanent=True)
        print(f"Deleted subject: {subject}")
    except SchemaRegistryError as exc:
        if exc.error_code == _SR_SUBJECT_NOT_FOUND:
            print(f"Subject not found (skipped): {subject}")
        else:
            raise


def value_subject_name(topic_name: str) -> str:
    return f"{topic_name}-value"


def is_subject_not_found(exc: BaseException) -> bool:
    return isinstance(exc, SchemaRegistryError) and exc.error_code == _SR_SUBJECT_NOT_FOUND


def is_schema_incompatible(exc: BaseException) -> bool:
    return isinstance(exc, SchemaRegistryError) and exc.error_code == _SR_INCOMPATIBLE


def get_schema_for_topic(topic_name: str) -> dict[str, Any] | None:
    """Fetch JSON schema for a topic from cache or Schema Registry."""
    sr_client = create_schema_registry_client()
    subject_name = value_subject_name(topic_name)
    schema_metadata = sr_client.get_latest_version(subject_name)
    schema_dict = json.loads(schema_metadata.schema.schema_str)
    return schema_dict