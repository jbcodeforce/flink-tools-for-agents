"""
Interactive prompt helpers for setup-cli.

Responsibilities:
  - Define the canonical set of fields that require user input (FIELD_PROMPTS).
  - Wrap typer.prompt() for single-field collection.
  - Iterate all missing required fields, prompt interactively or exit 1 when
    --non-interactive is set, and save config after every answer (crash-safe).
  - Ask a gate question about existing Confluent Cloud resources, then conditionally
    prompt for existing_env_id, existing_kafka_id, existing_flink_pool_id.

Design rules:
  - CONFLUENT_CLOUD_API_KEY / CONFLUENT_CLOUD_API_SECRET are NEVER prompted here;
    they are env-var pre-conditions checked by credential_checks.py.
  - save_config() is called after each answer so a Ctrl-C mid-session loses at
    most one answer.
  - non_interactive=True causes the function to return immediately with the still-
    missing fields; the caller is responsible for exiting with code 1.
  - Existing-resource fields are OPTIONAL — if the user says "no existing env",
    all three IDs stay None and Terraform creates everything fresh.
"""

from __future__ import annotations

from pathlib import Path

import typer

from tools.setup.project_config import EnvFinding, ProjectConfig, save_config


# ---------------------------------------------------------------------------
# Required field prompt catalogue
# ---------------------------------------------------------------------------

# Maps ProjectConfig field name → (human label, is_secret)
FIELD_PROMPTS: dict[str, tuple[str, bool]] = {
    "confluent_org_id": (
        "Confluent Cloud Organisation ID (e.g. a1b2c3d4-...)",
        False,
    ),
    "cloud_provider": (
        "Cloud provider for Kafka / Flink pool  [AWS / GCP / AZURE]",
        False,
    ),
    "cloud_region": (
        "Cloud region  (e.g. us-west-2 / europe-west1)",
        False,
    ),
    "cc_sa_env_mgr": (
        "Existing service account ID for environment manager  (sa-xxxxxx)",
        False,
    ),
}

# Display order — determines the order prompts are shown to the user.
_PROMPT_ORDER: list[str] = list(FIELD_PROMPTS.keys())

# Optional existing-resource fields prompted only when the user confirms they
# already have a Confluent Cloud environment.
_EXISTING_RESOURCE_PROMPTS: dict[str, tuple[str, bool]] = {
    "existing_env_id": (
        "Existing environment ID  (env-xxxxxx)",
        False,
    ),
    "existing_kafka_id": (
        "Existing Kafka cluster ID  (lkc-xxxxxx)  [leave blank to create new]",
        False,
    ),
    "existing_flink_pool_id": (
        "Existing Flink compute pool ID  (lfcp-xxxxxx)  [leave blank to create new]",
        False,
    ),
}


# ---------------------------------------------------------------------------
# Single-field prompt
# ---------------------------------------------------------------------------

def prompt_missing(field: str, label: str, is_secret: bool) -> str:
    """Prompt the user for a single missing field value.

    Args:
        field:     ProjectConfig field name (used only for context; not shown).
        label:     Human-readable prompt label shown to the user.
        is_secret: When True, input is hidden (passwords / API secrets).

    Returns:
        The non-empty string entered by the user.
    """
    while True:
        value: str = typer.prompt(label, hide_input=is_secret)
        value = value.strip()
        if value:
            return value
        typer.echo("  ✗  Value cannot be empty. Please try again.", err=True)


def prompt_optional(field: str, label: str) -> str | None:
    """Prompt for an optional value; return None if the user submits blank."""
    value: str = typer.prompt(label, default="")
    return value.strip() or None


# ---------------------------------------------------------------------------
# Environment-variable discovery
# ---------------------------------------------------------------------------

def confirm_env_findings(findings: list[EnvFinding], non_interactive: bool) -> bool:
    """Print values discovered in the environment and ask to accept them.

    Returns True when the values should be used.  Non-interactive mode prints
    and accepts.  Declining (False) means the caller ignores the findings and
    the normal prompts run.  Only IDs / regions are printed, never secrets.
    """
    if not findings:
        return False

    typer.echo("\nValues found in the environment:")
    width = max(len(f.var) for f in findings)
    for f in findings:
        typer.echo(f"  {f.var:<{width}}  ->  {f.field} = {f.value}")

    if non_interactive:
        return True
    return typer.confirm("Use these values?", default=True)


# ---------------------------------------------------------------------------
# Existing-environment gate
# ---------------------------------------------------------------------------

def prompt_existing_resources(
    config: ProjectConfig,
    project_dir: Path,
) -> ProjectConfig:
    """Ask whether the user has an existing Confluent Cloud environment.

    If yes, prompt for existing_env_id (required), and optionally
    existing_kafka_id and existing_flink_pool_id.  Save after each answer.

    If the user answers no (or if existing_env_id is already set), returns
    config unchanged.

    This prompt is skipped entirely in non-interactive mode — the caller
    simply leaves the existing_* fields as None (Terraform creates everything).
    """
    # Already answered (YAML or ENVIRONMENT_ID env var) — only fill the
    # remaining optional IDs that are still unset.
    if config.existing_env_id:
        return _prompt_remaining_existing(config, project_dir)
    if config.existing_env_id is not None:
        return config

    typer.echo("\n──────────────────────────────────────────────────────────")
    typer.echo("  Existing Confluent Cloud environment")
    typer.echo("──────────────────────────────────────────────────────────")
    typer.echo("  If you already have a Confluent Cloud environment with a")
    typer.echo("  Kafka cluster or Flink pool, Terraform can reuse them")
    typer.echo("  instead of creating new ones.")
    typer.echo()

    has_existing = typer.confirm(
        "Do you have an existing Confluent Cloud environment to reuse?",
        default=False,
    )

    if not has_existing:
        # Mark as explicitly declined so we don't ask again next run
        # We use a sentinel value that is distinct from None
        # (None = not yet asked; "" = declined)
        config = config.model_copy(update={"existing_env_id": ""})
        save_config(config, project_dir)
        return config

    # Prompt for environment ID (required if reusing)
    env_id = prompt_missing(
        "existing_env_id",
        _EXISTING_RESOURCE_PROMPTS["existing_env_id"][0],
        False,
    )
    config = config.model_copy(update={"existing_env_id": env_id})
    save_config(config, project_dir)

    return _prompt_remaining_existing(config, project_dir)


def _prompt_remaining_existing(
    config: ProjectConfig,
    project_dir: Path,
) -> ProjectConfig:
    """Prompt for the optional Kafka / Flink pool IDs that are not yet set."""
    for field in ("existing_kafka_id", "existing_flink_pool_id"):
        if getattr(config, field):
            continue
        value = prompt_optional(field, _EXISTING_RESOURCE_PROMPTS[field][0])
        config = config.model_copy(update={field: value})
        save_config(config, project_dir)
    return config


# ---------------------------------------------------------------------------
# Fill-missing loop (required fields)
# ---------------------------------------------------------------------------

def _missing_fields(config: ProjectConfig) -> list[str]:
    """Return required field names that are still None in config."""
    return [
        field
        for field in _PROMPT_ORDER
        if getattr(config, field, None) is None
    ]


def fill_missing(
    config: ProjectConfig,
    project_dir: Path,
    non_interactive: bool,
) -> tuple[ProjectConfig, list[str]]:
    """Collect values for all missing required fields.

    In interactive mode (non_interactive=False):
      - Prompts for each missing required field in PROMPT_ORDER.
      - Then asks the existing-environment gate question.
      - Calls save_config() after every answer (crash-safe).
      - Returns updated config and empty still-missing list.

    In non-interactive mode (non_interactive=True):
      - Does NOT prompt for anything.
      - Returns unchanged config and the list of still-missing required fields.
      - The caller should exit with code 1 if the list is non-empty.

    Args:
        config:          Current ProjectConfig (may have None fields).
        project_dir:     Project directory for save_config().
        non_interactive: If True, skip all prompts.

    Returns:
        (updated_config, still_missing_required_fields)
    """
    missing = _missing_fields(config)

    if non_interactive:
        return config, missing

    for field in list(missing):  # iterate snapshot; config mutated below
        label, is_secret = FIELD_PROMPTS[field]
        value = prompt_missing(field, label, is_secret)
        config = config.model_copy(update={field: value})
        save_config(config, project_dir)

    # Always ask about existing resources (gate is skipped internally if
    # already answered on a previous run).
    config = prompt_existing_resources(config, project_dir)

    return config, _missing_fields(config)
