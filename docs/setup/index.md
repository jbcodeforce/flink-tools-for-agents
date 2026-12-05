# setup-cli

The `setup-cli` tool verifies all prerequisites for a Streamhouse project, scaffolds the project folder, and generates the Terraform configuration needed to provision Confluent Cloud resources.

## Installation

```bash
uv sync --extra all
```

## Usage

```bash
# Interactive (human)
uv run setup-cli --project <project-name>

# Non-interactive (agent / CI)
uv run setup-cli --project <project-name> --non-interactive
```

## Options

| Option | Default | Description |
|---|---|---|
| `--project` / `-p` | *(required)* | Streamhouse project name (e.g. `st-finance`) |
| `--non-interactive` | `False` | Skip all prompts; exit 1 on missing fields |

## Exit codes

| Code | Meaning |
|---|---|
| `0` | All checks passed (or only warnings). Terraform is ready to run. |
| `1` | Missing config fields, or one or more checks failed. |

## What it checks

### System checks

| Check | Requirement |
|---|---|
| Python version | ≥ 3.12 |
| `uv` | Must be on PATH |
| Container runtime | `docker info` or (macOS 26+) `container info` — warns if absent, does not fail |

### Credential checks (env-var only — no live API calls)

| Check | Environment variable |
|---|---|
| Confluent Cloud API key | `CONFLUENT_CLOUD_API_KEY` |
| Confluent Cloud API secret | `CONFLUENT_CLOUD_API_SECRET` |
| Terraform | `terraform` binary must be on PATH |

!!! warning "Pre-condition"
    `CONFLUENT_CLOUD_API_KEY` and `CONFLUENT_CLOUD_API_SECRET` must be exported
    **before** running `setup-cli`. The tool will exit immediately with code 1 if
    they are missing.

## Answers file: `.streamhouse/setup.yaml`

`setup-cli` stores project-level answers in `<project-dir>/.streamhouse/setup.yaml`.
This file is created on first run and merged on subsequent runs — answers are never
overwritten unless the user edits the file directly.

```yaml title=".streamhouse/setup.yaml"
project_name: st-finance
confluent_org_id: a1b2c3d4-0000-0000-0000-000000000000
cloud_provider: AWS
cloud_region: us-west-2
cc_sa_env_mgr: sa-abc123
```

### Fields

| Field | Prompted? | Env-var fallback | Description |
|---|---|---|---|
| `project_name` | No | — | Set from `--project` flag |
| `confluent_org_id` | Yes | `CONFLUENT_CLOUD_ORGANIZATION_ID` | Confluent Cloud organisation ID |
| `cloud_provider` | Yes | — | `AWS`, `GCP`, or `AZURE` |
| `cloud_region` | Yes | — | Cloud region for Kafka cluster + Flink pool |
| `cc_sa_env_mgr` | Yes | — | Pre-existing service account ID (`sa-xxxxxx`) |

## Project folder structure

`setup-cli` creates a sibling directory next to `flink-tools-for-agents/`:

```
parent-dir/
├── flink-tools-for-agents/   ← this repo
└── st-finance/               ← created by setup-cli
    ├── .streamhouse/
    │   └── setup.yaml
    ├── IaC/
    │   └── ccloud/
    │       ├── provider.tf
    │       ├── variables.tf
    │       ├── env.tf
    │       ├── data.tf
    │       ├── kafka.tf
    │       ├── flink.tf
    │       ├── schema_registry.tf
    │       ├── outputs.tf
    │       ├── terraform.tfvars         ← generated from setup.yaml
    │       └── terraform.tfvars.example
    ├── pipelines/
    ├── docs/
    ├── scripts/
    ├── schemas/
    └── dbt/
```

## Next steps after setup-cli

Once `setup-cli` exits 0:

```bash
cd ../<project-name>/IaC/ccloud
terraform init
terraform apply
```

Then export the generated credentials from Terraform outputs:

```bash
export FLINK_API_KEY=$(terraform output -raw flink_api_key_id)
export FLINK_API_SECRET=$(terraform output -raw flink_api_key_secret)
export FLINK_ENV_ID=$(terraform output -raw environment_id)
export FLINK_ORG_ID=$(terraform output -raw organization_id)
export KAFKA_BOOTSTRAP_SERVERS=$(terraform output -raw kafka_bootstrap_endpoint)
export KAFKA_API_KEY=$(terraform output -raw kafka_api_key_id)
export KAFKA_API_SECRET=$(terraform output -raw kafka_api_key_secret)
export SCHEMA_REGISTRY_ENDPOINT=$(terraform output -raw schema_registry_rest_endpoint)
export SCHEMA_REGISTRY_API_KEY=$(terraform output -raw schema_registry_api_key_id)
export SCHEMA_REGISTRY_API_SECRET=$(terraform output -raw schema_registry_api_key_secret)
export CLOUD_PROVIDER=$(terraform output -raw cloud_provider)
export CLOUD_REGION=$(terraform output -raw cc_region)
```
