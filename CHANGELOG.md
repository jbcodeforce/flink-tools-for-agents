# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/), and the project adheres to
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed

- **Schema Registry helpers unified into a single shared module.** The duplicated helpers in
  `tools/dbt/schema_registry_helpers.py` and `tools/kafka/cm_lib/schema_registry.py` are deleted.
  Their canonical implementation now lives in the new `tools/schema_registry` package
  (`tools.schema_registry.helpers`, re-exported from `tools.schema_registry`), and every domain CLI
  imports from there. Local copies must not be reintroduced.
- **Intentional behavior change for the kafka domain** (previously an unreported drift): schema
  conversion no longer collapses nested Avro/JSON Schema records and arrays to a base type.
  `schema_to_columns` now — identically for both domains — resolves nested records/arrays into
  hierarchical `row<...>`/`array<...>` type strings and auto-detects Debezium CDC envelopes
  (`before`/`after`/`op`), building columns from the `after` record. Both CLIs now always produce
  the same column types from the same subject, and the new autouse `_clean_sr_env` test fixture
  guards against real `SCHEMA_REGISTRY_*` credentials leaking into the tests.

### Removed

- `tools/dbt/schema_registry_helpers.py` — import `SchemaFetcher`, `is_debezium_envelope`,
  `schema_to_columns`, `render_sources_yaml`, `render_model_yaml`, and `ColumnSpec` from
  `tools.schema_registry` instead.
- `tools/kafka/cm_lib/schema_registry.py` — the topic/subject helpers (`create_schema_registry_client`,
  `value_subject_name`, `is_subject_not_found`, `get_schema_for_topic`, `is_schema_incompatible`,
  `delete_subject`) move to `tools/kafka/cm_lib/sr_management.py`.

[#1]: https://github.com/jbcodeforce/flink-tools-for-agents/issues/1