"""Shared fixtures for Kafka tests that need a real broker.

Broker resolution order (first match wins):
  1. ``KAFKA_TEST_BOOTSTRAP`` env var (e.g. ``localhost:9092``) - use an existing broker.
  2. A broker already listening on ``localhost:9092``.
  3. A disposable Kafka container started with testcontainers (needs a running Docker daemon).
  4. Otherwise the dependent tests are skipped.

The tests never read Confluent Cloud settings from ``.env``: ``kafka_env`` overrides every
variable that ``tools.kafka.cm_lib.config`` consults.
"""

from __future__ import annotations

import os
import socket
import uuid
from collections.abc import Iterator

import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

LOCAL_BOOTSTRAP = "localhost:9092"


def _reachable(bootstrap: str) -> bool:
    host, _, port = bootstrap.rpartition(":")
    try:
        with socket.create_connection((host or "localhost", int(port)), timeout=1):
            return True
    except (OSError, ValueError):
        return False


@pytest.fixture(scope="session")
def kafka_bootstrap() -> Iterator[str]:
    """Bootstrap servers of a usable broker; skips the requesting test if none is available."""
    explicit = os.environ.get("KAFKA_TEST_BOOTSTRAP")
    if explicit:
        if not _reachable(explicit):
            pytest.fail(f"KAFKA_TEST_BOOTSTRAP={explicit!r} is not reachable")
        yield explicit
        return

    if _reachable(LOCAL_BOOTSTRAP):
        yield LOCAL_BOOTSTRAP
        return

    try:
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            from testcontainers.kafka import KafkaContainer
    except ImportError:
        pytest.skip("no broker on localhost:9092 and testcontainers is not installed (uv sync --extra dev)")

    try:
        container = KafkaContainer()  # connects to the Docker daemon
        container.start()
    except Exception as exc:  # docker daemon missing, image pull failure, ...
        pytest.skip(f"no broker on localhost:9092 and could not start a Kafka container: {exc}")
    try:
        yield container.get_bootstrap_server()
    finally:
        container.stop()


@pytest.fixture
def kafka_env(kafka_bootstrap: str, monkeypatch: pytest.MonkeyPatch) -> str:
    """Point the Kafka helpers at the test broker, ignoring any real credentials in the env."""
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", kafka_bootstrap)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    monkeypatch.setenv("KAFKA_API_KEY", "")
    monkeypatch.setenv("KAFKA_API_SECRET", "")
    monkeypatch.delenv("KAFKA_SASL_MECHANISM", raising=False)
    return kafka_bootstrap


@pytest.fixture
def topic_name(kafka_env: str) -> Iterator[str]:
    """A unique, pre-created topic that is deleted after the test."""
    name = f"test_{uuid.uuid4().hex[:12]}"
    admin = AdminClient({"bootstrap.servers": kafka_env})
    for future in admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)]).values():
        future.result(timeout=30)
    yield name
    try:
        admin.delete_topics([name])
    except Exception:
        pass  # best effort; a container is disposable anyway


@pytest.fixture
def consume_all(kafka_env: str):
    """Return ``consume(topic, expected, timeout)`` -> list of (key_bytes, value_bytes)."""

    def _consume(topic: str, expected: int = 1, timeout: float = 20.0) -> list[tuple[bytes | None, bytes | None]]:
        consumer = Consumer(
            {
                "bootstrap.servers": kafka_env,
                "group.id": f"test-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        records: list[tuple[bytes | None, bytes | None]] = []
        try:
            consumer.subscribe([topic])
            import time

            deadline = time.monotonic() + timeout
            while len(records) < expected and time.monotonic() < deadline:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(f"consume error: {msg.error()}")
                records.append((msg.key(), msg.value()))
        finally:
            consumer.close()
        return records

    return _consume
