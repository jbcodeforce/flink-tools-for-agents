#!/usr/bin/env python3
"""
setup-cli — Verify prerequisites and scaffold a Streamhouse project.

Usage (human — interactive):
  uv run setup-cli --project st-finance

Usage (agent / CI — non-interactive):
  uv run setup-cli --project st-finance --non-interactive

Flow:
  1. Resolve project folder (sibling of this repo)
  2. Create .streamhouse/ skeleton
  3. Load config; seed unset fields from env vars (org, cloud, region, env, ...)
  4. Run system checks (Python, uv, container runtime)
  5. Run credential checks (CC API keys, terraform)
  6. Prompt for any missing config fields (or exit 1 if --non-interactive)
  7. Save config
  8. Scaffold IaC/ccloud/ Terraform template + terraform.tfvars, then
     docs/, scripts/, pipelines/, mkdocs.yml and .gitignore
  9. Print Rich report
  10. Exit 0 (ok/warn) or 1 (fail / missing fields)

Exit codes:
  0  All checks passed (or only warnings).
  1  One or more checks failed, or missing answers remain.
  2  Hard internal error (unexpected exception).
"""

from __future__ import annotations

import sys

import typer

from tools.setup.credential_checks import run_credential_checks
from tools.setup.project_config import (
    discover_env,
    default_project_dir,
    ensure_project_dirs,
    load_config,
    missing_required_env_vars,
    save_config,
    seed_from_env,
)
from tools.setup.project_scaffold import scaffold_project
from tools.setup.prompt_helpers import confirm_env_findings, fill_missing
from tools.setup.report import print_report, worst_status
from tools.setup.system_checks import run_system_checks
from tools.setup.terraform_scaffold import scaffold_terraform

app = typer.Typer(
    name="setup-cli",
    help="Verify prerequisites and scaffold a Streamhouse project.",
    no_args_is_help=True,
)


@app.command()
def main(
    project: str = typer.Option(
        ..., "--project", "-p",
        help="Streamhouse project name (e.g. st-finance).",
    ),
    non_interactive: bool = typer.Option(
        False, "--non-interactive",
        help="Skip all prompts; exit 1 on missing fields (agent / CI mode).",
    ),
) -> None:
    """Verify prerequisites and scaffold a Streamhouse project."""

    # ------------------------------------------------------------------
    # 1. Resolve project folder and create .streamhouse/ skeleton
    # ------------------------------------------------------------------
    project_dir = default_project_dir(project)
    ensure_project_dirs(project_dir)

    # ------------------------------------------------------------------
    # 2. Load config; seed unset fields from environment variables
    # ------------------------------------------------------------------
    config = load_config(project_dir)
    config = config.model_copy(update={"project_name": project})

    findings = discover_env(config)
    if confirm_env_findings(findings, non_interactive):
        config = seed_from_env(config, findings)

    # ------------------------------------------------------------------
    # 3. Hard pre-condition: CC API keys must be set before anything else
    # ------------------------------------------------------------------
    missing_env = missing_required_env_vars()
    if missing_env:
        typer.echo(
            f"[error] The following environment variables must be set before running setup-cli:\n"
            + "\n".join(f"  export {v}=<value>" for v in missing_env),
            err=True,
        )
        raise typer.Exit(1)

    # ------------------------------------------------------------------
    # 4. System checks + credential checks
    # ------------------------------------------------------------------
    all_results = []
    all_results.extend(run_system_checks())
    all_results.extend(run_credential_checks())

    # ------------------------------------------------------------------
    # 5. Collect missing config fields; prompt or bail
    # ------------------------------------------------------------------
    config, still_missing = fill_missing(config, project_dir, non_interactive)

    if still_missing:
        typer.echo(
            "\n[error] The following fields are required but not set:\n"
            + "\n".join(f"  {f}" for f in still_missing)
            + "\n\nEdit .streamhouse/setup.yaml or re-run without --non-interactive.",
            err=True,
        )

    # ------------------------------------------------------------------
    # 6. Persist config
    # ------------------------------------------------------------------
    save_config(config, project_dir)

    # ------------------------------------------------------------------
    # 7. Scaffold Terraform template
    # ------------------------------------------------------------------
    scaffold_terraform(config, project_dir)
    scaffold_project(config, project_dir)

    # ------------------------------------------------------------------
    # 8. Print report
    # ------------------------------------------------------------------
    print_report(all_results)

    if still_missing:
        raise typer.Exit(1)

    # Exit 1 on hard failures; 0 for ok or warn
    status = worst_status(all_results)
    raise typer.Exit(1 if status == "fail" else 0)
