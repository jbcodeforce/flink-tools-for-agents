# Agent Description — tools/kafka

## Domain Purpose

Manage Kafka topics, register/list/delete schemas in Confluent Schema Registry, and clean up
stale Flink tables. Acts as the infrastructure layer that other tool domains (flink, dbt) rely
on before deploying pipelines.

## Module Map

| File | Type | Role |
|---|---|---|
| `register_schema.py` | CLI | `register`, `list`, `delete` schema commands against Schema Registry |
| `table_cleanup.py` | CLI | Flink table inventory and selective cleanup |
| `manifest_flow.py` | Library | Shared `emit_manifest` flow (print, dry-run, write, guidance) used by both `list` commands; framework-agnostic |
| `drop_tables_manifest.py` | Library | Builds a table-drop manifest from a topic inventory |
| `kafka_client.py` | Library | Pure-library facade over `cm_lib` — stable import surface for topic listing helpers |
| `cm_lib/kafka_cluster_admin.py` | Library | Confluent Kafka AdminClient helpers (topic listing, metadata) |
| `cm_lib/kafka_avro_producer.py` | Library | Avro record serialization and Schema Registry integration |
| `cm_lib/kafka_json_producer.py` | Library | JSON record serialization, validation and Schema Registry integration |
| `cm_lib/config.py` | Library | Env-var-derived Kafka/Schema Registry config helpers |
| `cm_lib/sr_management.py` | Library | Schema Registry management helpers (client creation, subject lifecycle, error classification) |

Schema conversion (schema dict → columns) and YAML rendering are shared across domains and live in
the `tools/schema_registry` module — import from there; do not duplicate or re-implement them here.

## Agent Tasks

- Register schemas before deploying Flink pipelines via `register_schema.py`
- Audit and clean up stale Flink tables via `table_cleanup.py`
- List Kafka topics for manifest generation using helpers in `kafka_client.py`
- Build table-drop manifests via `drop_tables_manifest.py` before running `undeploy`

## Key Conventions

- Both CLIs use `argparse` (sub-commands: `list`/`drop`, `register`/`list`/`delete`/`debug-refs`); invoke with `uv run <entry-point>`
- `kafka_client.py` is a pure library — no CLI surface; import it from other modules
- Credentials are always read from environment variables; never hardcode them
- Tests live in `tests/`; run with `uv run pytest tools/kafka/`

## Success Checks

```bash
uv run flink-sql-register --help
uv run flink-sql-cleanup --help
uv run pytest tools/kafka/ -q
```
