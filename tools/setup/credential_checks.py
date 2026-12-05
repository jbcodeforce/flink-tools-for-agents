"""
Credential and tooling checks for setup-cli.

Checks in this module verify prerequisites that are user-environment concerns
(env-vars, installed tools), not Confluent Cloud resources — those are created
by Terraform after setup-cli completes.

Checks:
  check_confluent_api_keys()   CONFLUENT_CLOUD_API_KEY / SECRET present in env
  check_terraform()            `terraform` binary on PATH and responding
  run_credential_checks()      run all checks, return list[CheckResult]
"""

from __future__ import annotations

import os
import subprocess

from tools.setup.system_checks import CheckResult


# ---------------------------------------------------------------------------
# Confluent Cloud API key pre-condition
# ---------------------------------------------------------------------------

_API_KEY_VARS = ("CONFLUENT_CLOUD_API_KEY", "CONFLUENT_CLOUD_API_SECRET")


def check_confluent_api_keys() -> list[CheckResult]:
    """Return one CheckResult per required Confluent Cloud env-var."""
    results: list[CheckResult] = []
    for var in _API_KEY_VARS:
        value = os.environ.get(var, "").strip()
        if value:
            results.append(CheckResult(name=var, status="ok", detail="set"))
        else:
            results.append(
                CheckResult(
                    name=var,
                    status="fail",
                    detail=f"{var} is not set — export it before running setup-cli",
                )
            )
    return results


# ---------------------------------------------------------------------------
# Terraform tooling check
# ---------------------------------------------------------------------------

def check_terraform() -> CheckResult:
    """Verify `terraform` is on PATH and returns a version string."""
    try:
        result = subprocess.run(
            ["terraform", "version"],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except FileNotFoundError:
        return CheckResult(
            name="terraform",
            status="fail",
            detail="terraform not found — install from https://developer.hashicorp.com/terraform/install",
        )
    except subprocess.TimeoutExpired:
        return CheckResult(name="terraform", status="fail", detail="terraform version timed out")

    if result.returncode == 0:
        version_line = result.stdout.strip().split("\n")[0]
        return CheckResult(name="terraform", status="ok", detail=version_line)

    return CheckResult(name="terraform", status="fail", detail=result.stderr.strip() or "terraform returned non-zero")


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

def run_credential_checks() -> list[CheckResult]:
    """Run all credential / tooling checks and return results in order."""
    results: list[CheckResult] = []
    results.extend(check_confluent_api_keys())
    results.append(check_terraform())
    return results
