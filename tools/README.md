# Tools — CLI Reference

Reusable CLI tools for managing Confluent Cloud Flink SQL projects, dbt streaming models,
and Kafka/Schema Registry operations. Every tool in this folder is invoked via `uv run <entry-point>`
from the repository root (or `uv run python -m <module>` for the two module-only tools).

All tools load credentials from environment variables or a `.env` file — by default the repo-root
`.env` or `~/.confluent/.env`, overridable with `CONFLUENT_ENV_FILE=/path/to/.env`. Run `--help`
for any tool or sub-command to see the full option list.

## Tools overview

| Entry point | Domain | What it does |
|-------------|--------|--------------|
| `flink-sql-deploy` | flink | Deploy / undeploy / drop Flink SQL statement groups via the confluent-sql REST API |
| `flink-sql-snapshot` | flink | Run a bounded snapshot query against a Flink table |
| `flink-sql-stream` | flink | Run a continuous streaming query against a Flink table |
| `generate-manifest` | flink | Generate `deploy_manifest.json` from a SQL directory or a dbt project |
| `flink-sql-register` | kafka | Register / list / delete / debug Schema Registry schemas |
| `flink-sql-cleanup` | kafka | List Kafka topics into a drop manifest, then drop the Flink tables |
| `flink-sql-migrate-dbt` | dbt | Migrate Flink SQL DML to dbt streaming models (file or folder) |
| `sl-dbt` | dbt | Scaffold and manage shift-left dbt projects |
| `python -m tools.dbt.sql_to_dbt_yaml` | dbt | Generate a `models:` YAML block from a dbt SQL model |
| `python -m tools.flink.from_csv.query_csv_cli` | flink | Generate an Avro schema + Flink SQL template from a CSV file |

---

## flink-sql-deploy

**What it does:** Deploy, undeploy, or drop Flink SQL statement groups on Confluent Cloud using
a `deploy_manifest.json`. The manifest lists statement groups (with SQL files, undeploy order and
optional table-drop entries). Statements are submitted in order, unchanged statements are skipped
(unless `--rerun`), and the deploy state is tracked on disk so re-runs are idempotent.

**Required env vars:** `FLINK_API_KEY`, `FLINK_API_SECRET`, `FLINK_REST_ENDPOINT`, `FLINK_ENV_ID`,
`FLINK_ORG_ID`, `FLINK_COMPUTE_POOL_ID`, `FLINK_DATABASE_NAME`, `CLOUD_PROVIDER` (`aws|gcp|azure`),
`CLOUD_REGION`.

**Invocation:**

```bash
# Inspect the manifest (group names + statement counts)
uv run flink-sql-deploy --sql-dir ./my-pipeline groups

# Deploy a group (or 'all'); unchanged statements are skipped
uv run flink-sql-deploy --sql-dir ./my-pipeline deploy --group sources

# Force redeploy of everything in the group
uv run flink-sql-deploy --sql-dir ./my-pipeline deploy --group facts --rerun

# Undeploy a group, or everything (drops tables from the manifest too)
uv run flink-sql-deploy --sql-dir ./my-pipeline undeploy --group facts
uv run flink-sql-deploy --sql-dir ./my-pipeline undeploy
uv run flink-sql-deploy --sql-dir ./my-pipeline undeploy --no-drop-tables

# Drop tables listed in the manifest (no statement deletes)
uv run flink-sql-deploy --sql-dir ./my-pipeline drop_tables
```

The `--sql-dir` must contain `deploy_manifest.json` (see `generate-manifest` below).
`undeploy --group all` also drops tables unless `--no-drop-tables` is passed. `drop_tables`
drops only tables; with a dict-based `drop_tables` manifest it requires `--group <name>`.

---

## flink-sql-snapshot

**What it does:** Run a bounded snapshot query against a Flink table on Confluent Cloud — executes
the query, fetches results, then deletes the statement (unless `--keep-statement`).

**Required env vars:** same as `flink-sql-deploy`.

**Invocation:**

```bash
# Simple SELECT built from the table name
uv run flink-sql-snapshot --table orders --limit 10

# Columns + WHERE clause (without the WHERE keyword)
uv run flink-sql-snapshot --table orders --columns "order_id, amount" --where "amount > 100"

# Raw SQL (overrides --table builder options)
uv run flink-sql-snapshot --sql "SELECT count(*) AS cnt FROM orders" --output json

# JSON / CSV output, keep the statement, suppress metadata
uv run flink-sql-snapshot --table orders --output csv --keep-statement --quiet-meta
```

Options: `--table` / `--sql` (mutually exclusive, one required), `--columns` (default `*`),
`--where`, `--limit`, `--statement-name` (default `snapshot-<table>-<timestamp>`),
`--output table|json|csv`, `--json` (shorthand for `--output json`), `--as-dict`,
`--timeout` (default `STATEMENT_TIMEOUT_SEC`), `--keep-statement`, `--quiet-meta`.

---

## flink-sql-stream

**What it does:** Run a continuous streaming query against a Flink table on Confluent Cloud —
prints rows as they arrive and stops after `--max-rows` (or Ctrl+C), deleting the statement on exit
(unless `--keep-statement`).

**Required env vars:** same as `flink-sql-deploy`.

**Invocation:**

```bash
# Stream rows from a table
uv run flink-sql-stream --table orders

# Bounded stream, per-row output format
uv run flink-sql-stream --table orders --max-rows 20 --output csv

# Raw SQL with an explicit statement name and startup timeout
uv run flink-sql-stream --sql "SELECT * FROM orders WHERE amount > 100" --timeout 30
```

Options: `--table` / `--sql` (mutually exclusive), `--columns` (default `*`), `--where`,
`--limit`, `--statement-name` (default `stream-<table>-<timestamp>`), `--output table|json|csv`,
`--as-dict`, `--timeout` (default `STATEMENT_TIMEOUT_SEC`), `--max-rows` (default: run until Ctrl+C),
`--keep-statement`, `--quiet-meta`.

---

## generate-manifest

**What it does:** Generate a `deploy_manifest.json` for `flink-sql-deploy` — either from a folder of
Flink SQL files or from a dbt-confluent project (requires `dbt compile` first).

File naming convention (raw SQL folder): `ddl.<table>.sql` → `ddl` group, `dml.<table>.sql` → `pipeline`
group, `data.<name>.sql` → `data` group, `scenario.<name>.sql` → `scenario` group.

**Invocation:**

```bash
# From a SQL directory (dry-run first)
uv run generate-manifest --sql-dir ./my-pipeline --dry-run

# Write deploy_manifest.json
uv run generate-manifest --sql-dir ./my-pipeline

# Custom statement-name prefix / overwrite an existing manifest
uv run generate-manifest --sql-dir ./my-pipeline --prefix my-demo --overwrite

# From a dbt-confluent project (auto-discovers the project root by searching
# for dbt_project.yml or sl_dbt.yaml starting at --sql-dir; requires: uv sync --extra dbt)
uv run generate-manifest --sql-dir ./code/dbt/my_project --dbt
```

Options: `--sql-dir` (required), `--prefix` (default: folder name slug; ignored in `--dbt` mode),
`--overwrite`, `--dry-run`, `--dbt`.

---

## flink-sql-register

**What it does:** Register, list, or delete Avro/JSON schemas in Confluent Schema Registry.
Subject defaults to `namespace.name` (AVRO `.avsc`) or the JSON schema `title`; override with
`--subject`. Schema type is inferred from the extension (`.avsc` → AVRO, `.json` → JSON) or set with `--type`.

**Required env vars:** `SCHEMA_REGISTRY_ENDPOINT`, `SCHEMA_REGISTRY_API_KEY`, `SCHEMA_REGISTRY_API_SECRET`
(default `~/.confluent/.env`, override with `CONFLUENT_ENV_FILE`).

**Invocation:**

```bash
# Register a schema file
uv run flink-sql-register register ./schemas/orders.avsc
uv run flink-sql-register register ./schemas/orders.json --type JSON --subject orders-value

# List subjects and write schema-manifest.json
uv run flink-sql-register list --output schema-manifest.json

# Show which schema IDs reference a subject (diagnoses SR error 42206)
uv run flink-sql-register debug-refs orders-value

# Delete subjects marked for delete in the manifest (soft delete)
uv run flink-sql-register delete --manifest schema-manifest.json --dry-run
uv run flink-sql-register delete --manifest schema-manifest.json

# Permanent delete (implies --resolve-references: deletes referencing schemas first)
uv run flink-sql-register delete --manifest schema-manifest.json --permanent --dry-run
uv run flink-sql-register delete --manifest schema-manifest.json --permanent
```

`delete` is dry-run-first: pass `--dry-run` to print what would be deleted without any API calls.
`--permanent` implies `--resolve-references`.

---

## flink-sql-cleanup

**What it does:** Inventory Kafka topics into an editable drop manifest, then drop the corresponding
Flink tables via the confluent-sql REST API. The manifest is a JSON file where each topic maps to a
table and a `drop` flag you can edit by hand.

**Required env vars:** Kafka credentials (`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_API_KEY`/`KAFKA_API_SECRET`
or `KAFKA_SECURITY_PROTOCOL=PLAINTEXT` for local) plus the Flink env vars listed above for `drop`.

**Invocation:**

```bash
# Build a drop manifest from Kafka topics (default: drop_tables_manifest.json)
uv run flink-sql-cleanup list
uv run flink-sql-cleanup list --output drop_manifest.json --include-internal --statement-prefix my-demo

# Edit the manifest (set "drop": true for the tables you want), then drop
uv run flink-sql-cleanup drop --manifest drop_manifest.json --dry-run
uv run flink-sql-cleanup drop --manifest drop_manifest.json
```

Options: `list` — `--output` (default `drop_tables_manifest.json`), `--dry-run`,
`--include-internal` (include internal topics like `__consumer_offsets`), `--statement-prefix`
(default `cleanup-drop`); `drop` — `--manifest` (required), `--dry-run`.

---

## flink-sql-migrate-dbt

**What it does:** Migrate Flink SQL into dbt streaming models. Five sub-commands cover the full
workflow — single-file migration, folder-wide migration with resume tracking, raw-table scaffolding,
key-constraint inference, and product-tag injection.

**Invocation:**

```bash
# Migrate a single DML file (dry-run to stdout)
uv run flink-sql-migrate-dbt migrate-one-file dml.orders.sql ./my-dbt-project/models/orders

# Write output files (model SQL + schema.yml + sources.yaml)
uv run flink-sql-migrate-dbt migrate-one-file dml.orders.sql ./models/orders --write --force

# Override materialization and ref mapping
uv run flink-sql-migrate-dbt migrate-one-file dml.orders.sql ./models/orders \
  --materialized streaming_table --ref-table raw_orders=stg_orders --write

# CI check: exit 1 if the output would change
uv run flink-sql-migrate-dbt migrate-one-file dml.orders.sql ./models/orders --check

# Migrate an entire shift-left pipeline folder (mirrors pipelines/<product>/<layer>/
# into <dbt_project>/models/<layer>/<product>/)
uv run flink-sql-migrate-dbt migrate-sl-folder ./pipelines ./my-dbt-project --write
uv run flink-sql-migrate-dbt migrate-sl-folder ./pipelines ./my-dbt-project --product aqem --write
uv run flink-sql-migrate-dbt migrate-sl-folder ./pipelines ./my-dbt-project --exclude-file ./excluded.txt --write

# Scaffold raw tables referenced in pipelines but never declared
uv run flink-sql-migrate-dbt scaffold-missing-raws ./pipelines ./my-dbt-project --write

# Add primary-key / not_null constraints from distributed_by hints
uv run flink-sql-migrate-dbt add-key-constraints ./my-dbt-project --write

# Inject tags=['<product_name>'] into {{ config(...) }} blocks (reads tracking.yml)
uv run flink-sql-migrate-dbt add-tags ./pipelines ./my-dbt-project --write
```

Key options (`migrate-one-file`): `--ddl-file`, `--model-name`, `--materialized` (default
`streaming_table`), `--ref-table TABLE=MODEL` (repeatable), `--write`, `--force`, `--check`,
`--dbt-project-dir`, `--dbt-target` (default `dev`), `--dbt-profiles-dir`, `--source-project-dir`,
`--source-name`, `--no-sources`, `--seed-name`.
Key options (`migrate-sl-folder`): `--write`, `--force`, `--exclude-file`, `--product`.

`migrate-sl-folder` writes a `tracking.yml` in the dbt project root recording each table's DML
SHA-256 and status — already-`done` tables are skipped on re-run unless `--force` is passed, so
large migrations can be safely interrupted and resumed.

---

## sl-dbt

**What it does:** Scaffold and manage shift-left dbt projects (data-product or kimball layout).
Keeps a small `sl_dbt.yaml` metadata file in the project root (written by `init`).

**Invocation:**

```bash
# Initialise a new project (type: data-product | kimball; profile is the dbt profile name)
uv run sl-dbt init ./my-project --type data-product --profile cc_flink

# Add a data product sub-tree (models/<name>/{sources,facts,dimensions} or
# models/{sources,intermediates,marts}/<name> for kimball)
uv run sl-dbt add-data-product ./my-project orders_domain

# Add a table (source | dimension | fact | other)
uv run sl-dbt add-table ./my-project raw_orders orders_domain --table-type source
uv run sl-dbt add-table ./my-project dim_customers orders_domain --table-type dimension

# Scaffold a raw Kafka-topic table (ddl.<topic>.sql + dml.<topic>.sql + sources.yaml)
uv run sl-dbt add-raw-topic ./my-project raw_customers

# Fetch a Schema Registry topic and write dbt YAML into the project
uv run sl-dbt get-schema-existing-topic-to-dbt ./my-project orders_topic
uv run sl-dbt get-schema-existing-topic-to-dbt ./my-project orders_topic --output model --schema-name src_orders
```

`get-schema-existing-topic-to-dbt` reads the key/value schema under `{topic}-key` / `{topic}-value`
(default suffix `value`); `--subject-suffix` overrides. `--output sources` (default) upserts a table
entry into `<pipelines_dir>/models/sources.yaml`; `--output model` writes a standalone
`<pipelines_dir>/models/<schema-name>.yml`. Debezium CDC envelopes (before/after/op) are unwrapped
and columns are built from the `after` record.

Requires an initialized project (`sl-dbt init` first) for every command except `init`.

---

## sql_to_dbt_yaml (module)

**What it does:** Parse a dbt SQL model and emit a ready-to-paste `models:` YAML block. Resolves
column names and types by stripping Jinja, parsing with sqlglot, walking upstream `{{ ref('...') }}`
models for their column definitions (recursively expanding `SELECT *` chains), and inferring types
for each output column (`CAST`, `GREATEST`, `COALESCE`, plain pass-throughs, aliases).

**Invocation** (module, no registered entry point):

```bash
uv run python -m tools.dbt.sql_to_dbt_yaml model.sql --project-root ./my-project --yaml
```

Options: `--project-root` (default: auto-detect by walking up from the SQL file),
`--model-name` (default: the SQL file's stem), `--yaml` (write `<model>.yml` next to the SQL file
instead of printing to stdout).

---

## from_csv (module)

**What it does:** Read a CSV file (first row = headers), infer column types, generate a valid Avro
schema, write it next to the current working directory as `schemas/<table_name>.asvc`, register it
in Schema Registry, and print a Flink SQL snapshot-query template. Requires the Flink table to be
registered in the catalog first.

**Invocation** (module, no registered entry point):

```bash
uv run python -m tools.flink.from_csv.query_csv_cli ./data/test_users.csv --sql ./query.sql
```

Options: `--sql` (path to an existing SQL file to print; default: `SELECT * FROM <table_name>;`).
Type inference (per column): `^\d+$` → int, `^\d+\.\d+$` → float, true/false → boolean,
ISO date/time → string, otherwise string.

---

## Conventions & success checks

- Run from the repository root; every command below assumes that.
- `uv run <entry-point> --help` for any entry point above.
- Dry-run first: `generate-manifest --dry-run`, `flink-sql-migrate-dbt migrate-one-file` (default),
  `flink-sql-register delete --dry-run`, `flink-sql-cleanup drop --dry-run`, `flink-sql-cleanup list --dry-run`.
- After `uv sync --extra all`, the following must succeed:
  `uv run flink-sql-deploy --help`, `uv run flink-sql-snapshot --help`, `uv run flink-sql-stream --help`,
  `uv run generate-manifest --help`, `uv run flink-sql-migrate-dbt --help`, `uv run sl-dbt --help`,
  `uv run flink-sql-register --help`.
- Tests: `uv run pytest` (Flink suite in `tools/flink/tests`, dbt in `tools/dbt/tests`, Kafka in `tools/kafka/tests`).
