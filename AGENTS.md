# Agent Description — flink-tools-for-agents

## Repository Overview

This repository contains reusable CLI tools for managing Streamhouse with Confluent Cloud projects, 
deployments, dbt streaming model migrations, and Kafka/Schema Registry operations on Confluent Cloud.

Each tool domain is packaged as a Python module under `tools/` and backed by a Bob/Claude agent
skill under `.agents/skills/`, enabling AI agents to invoke the tools via shell commands.

This is **not** a learning or demo repository. All code here is meant to be stable, testable,
and importable by other projects.

## Repository Structure

| Path | Description | Detail |
|---|---|---|
| `tools/flink/` | Flink SQL deploy & manifest tools | See [`tools/flink/AGENTS.md`](tools/flink/AGENTS.md) |
| `tools/dbt/` | dbt streaming migration & project tools | See [`tools/dbt/AGENTS.md`](tools/dbt/AGENTS.md) |
| `tools/kafka/` | Kafka & Schema Registry tools | See [`tools/kafka/AGENTS.md`](tools/kafka/AGENTS.md) |
| `tools/setup/` | Streamhouse project setup & prerequisite checks | See [`tools/setup/AGENTS.md`](tools/setup/AGENTS.md) |
| `skills/` | IBM Bob, Claude, Pi, Codex,... skill definitions (SKILL.md) | Keep in sync with CLI interfaces |
| `docs/` | MkDocs user-facing documentation | Keep in sync with CLI changes |

> **Narrowing context:** When working within a single domain, read only that domain's `AGENTS.md`.
> Return here only when the task spans multiple domains or touches `skills/` or `docs/`.

## Agent Capabilities & Responsibilities

### Core Competencies Required
1. **Apache Flink & Confluent Cloud** — Flink SQL, statement lifecycle, Confluent SQL REST API
2. **dbt streaming** — dbt-confluent materialization, streaming tables, shift-left patterns
3. **Kafka & Schema Registry** — Confluent Kafka Python client, Avro/JSON schema management
4. **Python tooling** — Typer CLIs, Pydantic models, uv package management
5. **Build agent skills** - markdown files for agents instructions
6. **Documentation** — MkDocs Material, skill authoring

### Development Conventions
- **Package manager:** always use `uv`. Never use `pip install` directly.
- **Virtual env:** always `uv sync` before running; use `uv run <cmd>` for all tool invocations.
- **Python version:** 3.12+. Check `.python-version` for the pinned version.
- **Imports:** use absolute package imports from the `tools` namespace (e.g. `from tools.flink.manifest import manifest`). Never use `sys.path` manipulation.
- **CLI framework:** Typer for CLI tools. 
- **Credentials:** always load from environment variables or `.env` via `python-dotenv`. Never hardcode secrets.
- **Dry-run first:** all write operations must support a `--dry-run` flag that prints the intended changes without applying them.

### Primary Agent Tasks
- **Code maintenance:** Keep all CLI tools functional and up-to-date with dependency changes
- **Skill maintenance:** Do not update `.agents/skills/*/SKILL.md` files
- **Test coverage:** Ensure every CLI command has at least one test
- **Documentation sync:** Ensure `docs/` reflects current CLI interfaces
- **Dependency updates:** Review and apply package updates; never pin to EOL versions
- Always run `--dry-run` before `--write` when testing migration tools
- Never commit `.env` files or hardcoded credentials
- Keep the `tools/` namespace clean — no demo or study scripts here

### Testing
- Tests live under `tools/<domain>/tests/`.
- Run with `uv run pytest tools/<domain>/tests/`.
- Use `typer.testing.CliRunner` for Typer CLIs and standard `subprocess` for argparse CLIs.
- Every new CLI command needs at least one test covering the happy path.

### Skills
- Each skill lives in `skills/<domain>/SKILL.md`.
- Skill frontmatter must include `name`, `description`, `trigger_phrases`, and `prerequisites`.
- Skills invoke CLI tools via `uv run <entry-point> [args]` shell commands.
- Document all required env vars in the skill's prerequisites section.
- Provide at least two concrete usage examples per skill.
- Skill changes: update trigger phrases when new commands are added; verify examples against installed CLIs

### Docs
- Documentation lives in `docs/` and is built with MkDocs Material.
- Each domain has its own page under `docs/<domain>/index.md`.
- Docs changes: run `uv run mkdocs build --strict` and fix any warnings; add a new page for every new CLI command

## Success Metrics
- All entry points callable with `--help` after `uv sync --extra all`
- `uv run pytest` passes across all four domain test suites
- `uv run mkdocs build --strict` completes with no warnings
- Each skill has working examples verified against the installed CLIs

## Agent skills

### Issue tracker

Issues live in GitHub Issues (`gh` CLI). See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Multi-context: see `DOMAIN_MAP.md` and `docs/agents/domain.md`.
