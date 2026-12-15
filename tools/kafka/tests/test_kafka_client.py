"""Kafka client tests.

Broker-backed tests use the ``kafka_env`` / ``topic_name`` fixtures from ``conftest.py`` and
run against a local broker or a testcontainers Kafka; they skip when neither is available.
"""

import io
import json
from typing import Optional

from confluent_kafka import Producer
from fastavro import parse_schema, schemaless_reader, schemaless_writer
from pydantic import BaseModel, Field

from tools.kafka.cm_lib.kafka_cluster_admin import get_kafka_client_config, list_topics


class Boat(BaseModel):
    boat_id: int
    name: str
    model: str
    year_launch: Optional[int] = Field(None, description="When we hit the water")


def test_list_topics_sees_created_topic(kafka_env, topic_name):
    assert topic_name in list_topics()


def test_producer_delivers_message(kafka_env, topic_name, consume_all):
    errors: list = []
    delivered: list = []

    def on_delivery(err, msg) -> None:
        (errors if err is not None else delivered).append(err or msg)

    producer = Producer({**get_kafka_client_config(), "delivery.timeout.ms": 15000, "client.id": "producer_test"})
    producer.produce(topic=topic_name, key="key_1", value="value_1", on_delivery=on_delivery)
    assert producer.flush(20) == 0, "messages still queued after flush"

    assert not errors, f"delivery failed: {errors}"
    assert len(delivered) == 1
    assert consume_all(topic_name) == [(b"key_1", b"value_1")]


def test_avro_producer_round_trip(kafka_env, topic_name, consume_all, tmp_path):
    import py_avro_schema as pas

    from tools.kafka.cm_lib.kafka_avro_producer import KafkaAvroProducer

    namespace = "com.example.schemas"
    key_schema_path = tmp_path / "boats-key.avsc"
    key_schema_path.write_text('"string"', encoding="utf-8")
    value_schema = pas.generate(Boat, namespace=namespace)
    value_schema_path = tmp_path / "boats-value.avsc"
    value_schema_path.write_bytes(value_schema)

    producer = KafkaAvroProducer(topic_name, use_schema_registry=False)
    producer.specify_models_from_paths(key_schema_path, value_schema_path, namespace=namespace)
    boat = Boat(boat_id=2, name="X", model="414", year_launch=2000)

    assert producer.send_record(current_key="C001", current_value=boat)

    # send_record() returns True once the message is handed to the producer, so verify
    # delivery by reading it back and decoding with the same schema.
    [(key, value)] = consume_all(topic_name)
    assert key == b"C001"
    decoded = schemaless_reader(io.BytesIO(value), parse_schema(json.loads(value_schema)))
    assert decoded == boat.model_dump()


def test_fastavro_round_trip():
    import py_avro_schema as pas

    schema = parse_schema(json.loads(pas.generate(Boat, namespace="com.example.schemas")))
    boat = Boat(boat_id=2, name="X", model="414", year_launch=2000)

    buf = io.BytesIO()
    schemaless_writer(buf, schema, boat.model_dump())
    decoded = schemaless_reader(io.BytesIO(buf.getvalue()), schema)

    assert Boat(**decoded) == boat
