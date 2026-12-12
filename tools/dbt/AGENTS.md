# Agent Description — tools/dbt

## Domain Purpose

Convert Flink SQL DML statements into dbt streaming models, scaffold shift-left dbt projects, and generate dbt YAML from SQL models or Confluent Schema Registry schemas.

## Module Map

### `flink_dbt_migrate/` — DML-to-dbt Migration Pipeline

| File | Type | Role |
|---|---|---|
| `migrate_dml_to_dbt.py` | CLI | `migrate` command — migrate DML files or full pipeline folders |
| `migrate.py` | Library | Orchestrates the end-to-end migration workflow |
| `flink_sql_processor.py` | Library | Flink SQL parser — extracts table names, DML structure |
| `dbt_element_mgr.py` | Library | dbt file generator and merger (models, schema YAML) |
| `discover_deps.py` | Library | Dependency discovery across SQL files |
| `rewrite_refs.py` | Library | Rewrites SQL refs to dbt `{{ ref() }}` / `{{ source() }}` |
| `sl_discovery_mgr.py` | Library | Shift-left source discovery |
| `compare_sql.py` | Library | Before/after SQL comparison for dry-run output |
| `validate_compile.py` | Library | Runs `dbt compile` to validate migrated models |
| `type_map.py` | Library | Flink → dbt type mapping |
| `temp_write.py` | Library | Atomic temp-file write helpers |

### Other modules

| File | Type | Role |
|---|---|---|
| `sl_dbt.py` | CLI | Scaffold and manage shift-left dbt projects; `get-schema-existing-topic-to-dbt` generates dbt source/model YAML from Schema Registry schemas |
| `sql_to_dbt_yaml.py` | CLI | Generate dbt model YAML from SQL SELECT statements |
| `sql_parser.py` | Library | Shared SQL parsing utilities |
| `model_resolver.py` | Library | Resolves model names and paths within a dbt project |
| `type_inferrer.py` | Library | Infers dbt column types from SQL expressions |

Schema conversion (schema dict → columns) and YAML rendering are shared across domains and live in
the `tools/schema_registry` module (`SchemaFetcher`, `schema_to_columns`, `render_sources_yaml`,
`render_model_yaml`) — import from there; do not duplicate them in this domain.

## Agent Tasks

* Work from dbt folder
* Run with `uv run ...`
* Add pytest file under tests/ folder before writing the new method/function
* run wuth `uv run pytest -vs tests/test_....py`

### Key Conventions

- All CLIs use [Typer](https://typer.tiangolo.com/); invoke with `uv run <entry-point>`
- SQL parsing is centralised in `flink_dbt_migrate.flink_sql_processor.py` and `sql_parser.py` — do not duplicate code
- `flink_dbt_migrate.dbt_element_mgr.py` handles all file writes; never write dbt files directly from other modules
- `tmp/` is a scratch directory for migration work — never commit its contents
- The shared `tools.schema_registry.schema_to_columns` auto-detects a Debezium CDC envelope (fields
  `before`/`after`/`op`) and builds columns from `after` — the real row shape — instead of the
  envelope itself; it also resolves Avro's named-type-reuse shorthand (e.g. `after` referencing
  the `Value` record `before` already defines) and recurses into nested records/arrays to build
  hierarchical `row<...>`/`array<row<...>>` types rather than collapsing them to `string`. Use
  `is_debezium_envelope(schema, schema_type)` to detect this case separately (e.g. to log it).




