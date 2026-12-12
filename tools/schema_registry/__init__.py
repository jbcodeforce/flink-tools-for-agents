"""Shared Schema Registry helpers — the single canonical implementation for all domains.

Schema fetching, envelope detection, type mapping and YAML rendering all live
in :mod:`tools.schema_registry.helpers`; this package re-exports the public
interface so consumers can import from ``tools.schema_registry`` directly.
Domain tools (dbt, kafka, ...) must import from here and must not carry
their own local copies.
"""

from .helpers import (
    ColumnSpec,
    SchemaFetcher,
    is_debezium_envelope,
    render_model_yaml,
    render_sources_yaml,
    schema_to_columns,
)

__all__ = [
    "ColumnSpec",
    "SchemaFetcher",
    "is_debezium_envelope",
    "render_model_yaml",
    "render_sources_yaml",
    "schema_to_columns",
]