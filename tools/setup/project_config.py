"""
ProjectConfig — Pydantic v2 model for .streamhouse/setup.yaml.

What is stored here:
  - project_name           : set by --project flag
  - confluent_org_id       : read from CONFLUENT_CLOUD_ORGANIZATION_ID env var,
                             prompted once if missing, then persisted here
  - existing_env_id        : optional — ID of an existing Confluent Cloud
                             environment to reuse (env-xxx).  When set, Terraform
                             uses a data source instead of creating a new env.
  - existing_kafka_id      : optional — ID of an existing Kafka cluster (lkc-xxx)
  - existing_flink_pool_id : optional — ID of an existing Flink compute pool (lfcp-xxx)

What is NOT stored here (managed by Terraform / Terraform output):
  - Flink API keys / secrets
  - Kafka API keys / bootstrap servers
  - Schema Registry endpoint / keys

Pre-conditions (checked at startup, never stored):
  - CONFLUENT_CLOUD_API_KEY    must be set in the environment
  - CONFLUENT_CLOUD_API_SECRET must be set in the environment

Helpers:
  default_project_dir(project_name) -> Path   sibling folder next to this repo
  answers_path(project_dir)         -> Path   <project_dir>/.streamhouse/setup.yaml
  load_config(project_dir)          -> ProjectConfig
  save_config(config, project_dir)  -> None
  ensure_project_dirs(project_dir)  -> None   creates .streamhouse/ skeleton
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import NamedTuple, Optional

import yaml
from pydantic import BaseModel, ConfigDict


# ---------------------------------------------------------------------------
# Model
# ---------------------------------------------------------------------------

class ProjectConfig(BaseModel):
    """Minimal per-project configuration persisted in .streamhouse/setup.yaml.

    Only values that cannot be derived from environment variables or Terraform
    output are stored here.
    """

    model_config = ConfigDict(extra="ignore")

    # Project identity
    project_name: str = ""

    # Confluent Cloud organisation ID.
    # Read first from ORGANIZATION_ID; prompted once if absent.
    confluent_org_id: Optional[str] = None

    # Cloud / region — used to generate terraform.tfvars (default values provided).
    cloud_provider: Optional[str] = None   # e.g. "AWS", "GCP", "AZURE"
    cloud_region: Optional[str] = None     # e.g. "us-west-2"

    # Existing service account ID granted environment-manager role in Terraform.
    # Prompted once; never an env-var (it is project-specific, not user-global).
    cc_sa_env_mgr: Optional[str] = None

    # ---------------------------------------------------------------------------
    # Existing resources (optional — leave None to let Terraform create them)
    # ---------------------------------------------------------------------------
    # When set, Terraform will look up the existing resource via a data source
    # and skip creation.  The user is asked once whether they have an existing
    # environment; if yes they are prompted for each ID.

    existing_env_id: Optional[str] = None        # e.g. "env-abc123"
    existing_kafka_id: Optional[str] = None      # e.g. "lkc-abc123"
    existing_flink_pool_id: Optional[str] = None # e.g. "lfcp-abc123"


# ---------------------------------------------------------------------------
# Environment-variable helpers
# ---------------------------------------------------------------------------

#: Env-var aliases checked for the organisation ID (first non-empty wins).
_ORG_ENV_VARS = (
    "CONFLUENT_CLOUD_ORGANIZATION_ID",
    "ORGANIZATION_ID",
    "ORG_ID",
    "FLINK_ORG_ID",
)

#: API key / secret env-var names that must be present before setup continues.
REQUIRED_ENV_VARS = ("CONFLUENT_CLOUD_API_KEY", "CONFLUENT_CLOUD_API_SECRET")


#: ProjectConfig field -> env-var aliases (first non-empty wins).
FIELD_ENV_VARS: dict[str, tuple[str, ...]] = {
    "confluent_org_id": _ORG_ENV_VARS,
    "cloud_provider": ("CLOUD_PROVIDER",),
    "cloud_region": ("CLOUD_REGION",),
    "cc_sa_env_mgr": ("PRINCIPAL_ID",),
    "existing_env_id": ("ENVIRONMENT_ID",),
    "existing_kafka_id": ("KAFKA_CLUSTER_ID",),
    "existing_flink_pool_id": ("FLINK_COMPUTE_POOL_ID",),
}


def _first_env(names: tuple[str, ...]) -> Optional[tuple[str, str]]:
    """Return (var_name, value) for the first non-empty variable, or None."""
    for var in names:
        value = os.environ.get(var, "").strip()
        if value:
            return var, value
    return None


def org_id_from_env() -> Optional[str]:
    """Return the organisation ID from well-known environment variables, or None."""
    found = _first_env(_ORG_ENV_VARS)
    return found[1] if found else None


class EnvFinding(NamedTuple):
    """A config value discovered in the environment."""

    field: str
    var: str
    value: str


def discover_env(config: ProjectConfig) -> list[EnvFinding]:
    """List env-var values that would fill unset config fields.

    Values already in setup.yaml win.  An empty existing_env_id ("" = user
    declined to reuse an environment) is treated as unset, since an explicit
    ENVIRONMENT_ID overrides that earlier answer.
    """
    findings: list[EnvFinding] = []
    for field, names in FIELD_ENV_VARS.items():
        if getattr(config, field, None):
            continue
        found = _first_env(names)
        if found:
            var, value = found
            findings.append(
                EnvFinding(field, var, value.upper() if field == "cloud_provider" else value)
            )
    return findings


def seed_from_env(
    config: ProjectConfig,
    findings: Optional[list[EnvFinding]] = None,
) -> ProjectConfig:
    """Apply env findings (discovered now when not given) to unset config fields."""
    if findings is None:
        findings = discover_env(config)
    if not findings:
        return config
    return config.model_copy(update={f.field: f.value for f in findings})


def missing_required_env_vars() -> list[str]:
    """Return names of required env-vars that are not set."""
    return [v for v in REQUIRED_ENV_VARS if not os.environ.get(v, "").strip()]


# ---------------------------------------------------------------------------
# Path helpers
# ---------------------------------------------------------------------------

def default_project_dir(project_name: str) -> Path:
    """Return the sibling project folder: one level above the repo root.

    Directory layout::

        parent/
        ├── flink-tools-for-agents/   ← this repo
        └── <project_name>/           ← returned path
    """
    # __file__ = .../flink-tools-for-agents/tools/setup/project_config.py
    # parents[2] = flink-tools-for-agents/  (repo root)
    # parents[3] = parent directory
    repo_parent = Path(__file__).resolve().parents[3]
    return repo_parent / project_name


def answers_path(project_dir: Path) -> Path:
    """Return the canonical answers file path inside a project directory."""
    return project_dir / ".streamhouse" / "setup.yaml"


# ---------------------------------------------------------------------------
# Load / save
# ---------------------------------------------------------------------------

def load_config(project_dir: Path) -> ProjectConfig:
    """Load ProjectConfig from .streamhouse/setup.yaml; return empty model if absent."""
    path = answers_path(project_dir)
    if not path.exists():
        return ProjectConfig()
    with path.open() as fh:
        data = yaml.safe_load(fh) or {}
    return ProjectConfig.model_validate(data)


def save_config(config: ProjectConfig, project_dir: Path) -> None:
    """Persist ProjectConfig to .streamhouse/setup.yaml, creating dirs as needed."""
    path = answers_path(project_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as fh:
        yaml.dump(
            config.model_dump(exclude_none=False),
            fh,
            default_flow_style=False,
            sort_keys=True,
        )


# ---------------------------------------------------------------------------
# Directory scaffold
# ---------------------------------------------------------------------------

_STREAMHOUSE_DIR = ".streamhouse"


def ensure_project_dirs(project_dir: Path) -> None:
    """Create the minimum project skeleton under *project_dir*.

    Currently only `.streamhouse/` is created.  The full artifact tree
    (docs/, pipelines/, scripts/, IaC/, schemas/) will be scaffolded
    in the Extension iteration.
    """
    (project_dir / _STREAMHOUSE_DIR).mkdir(parents=True, exist_ok=True)
