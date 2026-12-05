# Agent Description — tools/setup

## Domain Purpose

Verify all prerequisites for a Streamhouse project, scaffold the project folder, and
generate the `.env` file so every downstream tool (`flink-sql-deploy`, `flink-sql-snapshot`,
`sl-dbt`, …) can run without further configuration.

Serves two callers:
- **Human:** `uv run setup-cli --project <name>` — interactive prompts for missing credentials
- **Agent:** `uv run setup-cli --project <name> --non-interactive --write-env` — machine-friendly,
  reads from `.streamhouse/setup.yaml`, exits non-zero on missing answers

## Module Map

| File | Type | Role |
|---|---|---|
| `setup_cli.py` | CLI | `setup-cli` entry point — orchestrates all checks |
| `project_config.py` | Library | `ProjectConfig` Pydantic model + load/save/folder helpers |
| `system_checks.py` | Library | Python/uv/Docker checks returning `CheckResult` |
| `credential_checks.py` | Library | Flink/Kafka/SR presence + live-ping checks |
| `prompt_helpers.py` | Library | `typer.prompt` wrappers + missing-field fill loop |
| `report.py` | Library | Rich table report printer |
| `terraform_scaffold.py` | Library | Copies `templates/IaC/ccloud/` into the project and writes `terraform.tfvars` |
| `project_scaffold.py` | Library | Creates `docs/`, `scripts/`, `pipelines/`, `mkdocs.yml`, `.gitignore` (idempotent, never overwrites) |
| `env_writer.py` | Library | Writes `.env` from `ProjectConfig` |

## Project Folder Convention

The Streamhouse project folder lives as a **sibling** of `flink-tools-for-agents/`:

```
parent-dir/
├── flink-tools-for-agents/   ← this repo
└── <project-name>/           ← created by setup-cli
    ├── .env
    ├── .streamhouse/
    │   └── setup.yaml
    ├── docs/
    ├── pipelines/
    ├── scripts/
    ├── IaC/
    └── schemas/
```

## Agent Tasks

- Maintain `setup_cli.py` orchestration in sync with check module APIs
- Keep `FIELD_TO_ENV` in `env_writer.py` aligned with credential var names in
  `tools/flink/cc_deploy/flink_deploy.py` and `tools/kafka/cm_lib/config.py`
- Tests live in `tests/`; run with `uv run pytest tools/setup/`

## Key Conventions

- All entry points use [Typer](https://typer.tiangolo.com/); invoke with `uv run setup-cli`
- `CheckResult` dataclass lives in `system_checks.py` and is imported by all check modules
- Exit codes: 0 = all ok, 1 = missing answers, 2 = hard failure

## Success Checks

```bash
uv run setup-cli --help
uv run setup-cli --project my-project --non-interactive --skip-ping
```
