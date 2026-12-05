---
name: setup-project
description: >
  Set up a new Streamhouse project — verify prerequisites, scaffold the project
  folder (docs, scripts, pipelines, mkdocs.yml, .gitignore, IaC), and generate
  the Terraform configuration needed to provision Confluent Cloud resources.
  Use when the user says "set up a streamhouse project", "get started",
  "create project <name>", "setup streamhouse", or "fresh clone".
trigger_phrases:
  - set up a streamhouse project
  - setup a streamhouse project named
  - setup streamhouse
  - create project
  - get started with streamhouse
  - fresh clone
  - scaffold a new project
prerequisites:
  - "uv installed; run `uv sync` in flink-tools-for-agents first"
  - "terraform installed (needed only for the provisioning step)"
  - "CONFLUENT_CLOUD_API_KEY and CONFLUENT_CLOUD_API_SECRET exported (required, never stored in files)"
  - "Optional, skip the matching question when set: CONFLUENT_CLOUD_ORGANIZATION_ID (or ORGANIZATION_ID), CLOUD_PROVIDER, CLOUD_REGION, PRINCIPAL_ID, ENVIRONMENT_ID, KAFKA_CLUSTER_ID, FLINK_COMPUTE_POOL_ID"
---

# Setup Project Skill

This skill is a **thin orchestration layer**.  All prerequisite checking, config
persistence, and project / IaC scaffolding is handled by the `setup-cli` tool.
The skill tells the agent which commands to run and how to interpret their output.

Example prompt: *"setup a streamhouse project named stream2-insur"* — the project
name is the value passed to `--project` (here `stream2-insur`).

---

## Prerequisites (before the first run)

The user must export two environment variables that authenticate the Confluent
Cloud Terraform provider.  These are **never** stored in files:

```bash
export CONFLUENT_CLOUD_API_KEY=<cloud-api-key>
export CONFLUENT_CLOUD_API_SECRET=<cloud-api-secret>
```

### Environment variables that pre-answer questions

`setup-cli` reads these before asking anything.  Each one that is set removes
the matching question.  Values already saved in `.streamhouse/setup.yaml` take
precedence over environment variables.

| Env var (first non-empty wins) | Config field | Notes |
|---|---|---|
| `CONFLUENT_CLOUD_ORGANIZATION_ID`, `ORGANIZATION_ID`, `ORG_ID`, `FLINK_ORG_ID` | `confluent_org_id` | required |
| `CLOUD_PROVIDER` | `cloud_provider` | required; upper-cased (`aws` → `AWS`) |
| `CLOUD_REGION` | `cloud_region` | required |
| `PRINCIPAL_ID` | `cc_sa_env_mgr` | required; service account `sa-xxxxxx` |
| `ENVIRONMENT_ID` | `existing_env_id` | optional; reuse an existing environment (skips the "existing environment?" question) |
| `KAFKA_CLUSTER_ID` | `existing_kafka_id` | optional; reuse an existing cluster |
| `FLINK_COMPUTE_POOL_ID` | `existing_flink_pool_id` | optional; reuse an existing compute pool |

---

## Human flow (interactive)

```bash
# 1. Run setup-cli — it prompts only for values that are not already set
#    in setup.yaml or in the environment
uv run setup-cli --project stream2-insur

# 2. Possible prompts (each skipped when its env var is set):
#    - Confluent Cloud Organisation ID
#    - Cloud provider  (AWS / GCP / AZURE)
#    - Cloud region    (e.g. us-west-2)
#    - Service account ID for environment manager  (sa-xxxxxx)
#    - Reuse an existing environment? (then Kafka cluster / Flink pool IDs)

# 3. After setup-cli exits 0, provision Confluent Cloud resources:
cd ../stream2-insur/IaC/ccloud
terraform init
terraform apply
```

---

## Agent flow (non-interactive)

### Step 0 — Check which values are already in the environment

Before asking the user anything, see which of the variables in the table above
are set (print names only, never values of the API key / secret):

```bash
for v in CONFLUENT_CLOUD_API_KEY CONFLUENT_CLOUD_API_SECRET CONFLUENT_CLOUD_ORGANIZATION_ID \
         ORGANIZATION_ID CLOUD_PROVIDER CLOUD_REGION PRINCIPAL_ID ENVIRONMENT_ID \
         KAFKA_CLUSTER_ID FLINK_COMPUTE_POOL_ID; do
  [ -n "$(printenv "$v")" ] && echo "set:   $v" || echo "unset: $v"
done
```

If `CONFLUENT_CLOUD_API_KEY` or `CONFLUENT_CLOUD_API_SECRET` is unset, stop and
ask the user to export them.  Ask the user only for the *required* values that
are unset; never invent an organisation ID, region, or service account.

### Step 1 — Run setup-cli

```bash
uv run setup-cli --project stream2-insur --non-interactive
```

**Exit code 0** → all checks passed, the project is scaffolded and
`IaC/ccloud/terraform.tfvars` is written.  Proceed to Step 3.

**Exit code 1** → missing config fields or a check failure.
Read the report output and proceed to Step 2.

### Step 2 — Fix missing values

Either have the user export the matching environment variable, or write the
value into the answers file:

```
../stream2-insur/.streamhouse/setup.yaml
```

| Field | Description | Example | Env var |
|---|---|---|---|
| `confluent_org_id` | Confluent Cloud Organisation ID | `a1b2c3d4-...` | `ORGANIZATION_ID` |
| `cloud_provider` | Cloud provider | `AWS` | `CLOUD_PROVIDER` |
| `cloud_region` | Cloud region | `us-west-2` | `CLOUD_REGION` |
| `cc_sa_env_mgr` | Existing service account ID | `sa-abc123` | `PRINCIPAL_ID` |
| `existing_env_id` | Optional: reuse environment | `env-abc123` | `ENVIRONMENT_ID` |
| `existing_kafka_id` | Optional: reuse Kafka cluster | `lkc-abc123` | `KAFKA_CLUSTER_ID` |
| `existing_flink_pool_id` | Optional: reuse Flink pool | `lfcp-abc123` | `FLINK_COMPUTE_POOL_ID` |

Then re-run:

```bash
uv run setup-cli --project stream2-insur --non-interactive
```

Repeat until exit code is 0.  Re-running is safe: scaffolding never overwrites
existing files (only `terraform.tfvars` is regenerated, and `.gitignore` gains
any missing entries).

### Step 3 — Run Terraform (confirm with the user first)

Terraform creates billable Confluent Cloud resources.  Show the plan and get
the user's approval before applying:

```bash
cd ../stream2-insur/IaC/ccloud
terraform init
terraform plan
# after the user approves:
terraform apply -auto-approve
```

Terraform provisions: Confluent environment, Kafka cluster, Flink compute pool,
Schema Registry API key, and all service accounts.  When `existing_env_id`,
`existing_kafka_id`, or `existing_flink_pool_id` are set, those resources are
looked up instead of created.

### Step 4 — Capture Terraform outputs as environment variables

After `terraform apply` succeeds, export the generated credentials:

```bash
# From ../stream2-insur/IaC/ccloud/
export FLINK_API_KEY=$(terraform output -raw flink_api_key_id)
export FLINK_API_SECRET=$(terraform output -raw flink_api_key_secret)
export KAFKA_BOOTSTRAP_SERVERS=$(terraform output -raw kafka_bootstrap_endpoint)
export KAFKA_API_KEY=$(terraform output -raw kafka_api_key_id)
export KAFKA_API_SECRET=$(terraform output -raw kafka_api_key_secret)
export SCHEMA_REGISTRY_ENDPOINT=$(terraform output -raw schema_registry_rest_endpoint)
export SCHEMA_REGISTRY_API_KEY=$(terraform output -raw schema_registry_api_key_id)
export SCHEMA_REGISTRY_API_SECRET=$(terraform output -raw schema_registry_api_key_secret)
export FLINK_ENV_ID=$(terraform output -raw environment_id)
export FLINK_ORG_ID=$(terraform output -raw organization_id)
export CLOUD_PROVIDER=$(terraform output -raw cloud_provider)
export CLOUD_REGION=$(terraform output -raw cc_region)
```

Do not write these values into files or commit them; `.env` is already in the
generated `.gitignore`.

---

## Project folder structure

`setup-cli` creates the following layout as a sibling of `flink-tools-for-agents/`:

```
stream2-insur/
├── .gitignore              # .env, terraform state/tfvars, .venv, site/ ...
├── .streamhouse/
│   └── setup.yaml          # ProjectConfig — org ID, cloud, region, SA, existing IDs
├── mkdocs.yml              # starter MkDocs Material config
├── docs/
│   └── index.md
├── scripts/
│   └── README.md
├── pipelines/              # Flink SQL / dbt, one sub-folder per data product
│   └── README.md
└── IaC/
    └── ccloud/
        ├── provider.tf
        ├── variables.tf
        ├── env.tf
        ├── data.tf
        ├── kafka.tf
        ├── flink.tf
        ├── schema_registry.tf
        ├── outputs.tf
        ├── terraform.tfvars         # generated from setup.yaml
        └── terraform.tfvars.example
```

`schemas/` and `dbt/` are not created by `setup-cli`; they are added by the
`kafka` and `dbt-project` skills when needed.

---

## Check report legend

| Icon | Meaning |
|---|---|
| ✓ green | Check passed |
| ⚠ yellow | Warning — review before continuing |
| ✗ red | Failure — must be fixed |

A red ✗ on `CONFLUENT_CLOUD_API_KEY`, `CONFLUENT_CLOUD_API_SECRET`, or
`terraform` means setup cannot continue until those are resolved.

---

## Usage examples

**1. Fresh project, nothing pre-set** — prompt: "setup a streamhouse project named stream2-insur"

```bash
uv run setup-cli --project stream2-insur --non-interactive   # exit 1, lists missing fields
# ask the user for the missing values, write them to
# ../stream2-insur/.streamhouse/setup.yaml, then:
uv run setup-cli --project stream2-insur --non-interactive   # exit 0
```

**2. Reuse an existing environment, values pre-set in the shell**

```bash
export ORGANIZATION_ID=... CLOUD_PROVIDER=AWS CLOUD_REGION=us-west-2 PRINCIPAL_ID=sa-abc123
export ENVIRONMENT_ID=env-abc123 KAFKA_CLUSTER_ID=lkc-abc123 FLINK_COMPUTE_POOL_ID=lfcp-abc123
uv run setup-cli --project stream2-insur --non-interactive   # exit 0, no questions
```
