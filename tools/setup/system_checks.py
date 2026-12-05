"""
System dependency checks for setup-cli.

Each check is a pure function returning a CheckResult.  Checks never prompt
the user — they probe the runtime environment and return ok / warn / fail.

New checks can be added by:
  1. Defining a function `check_<name>() -> CheckResult`
  2. Appending it to the list in `run_system_checks()`

macOS container runtime note:
  macOS 26+ ships `container` as the first-class OCI runtime.
  Docker Desktop may also be present.  We try `docker info` first (works on
  all platforms), then fall back to `container info` on macOS 26+.
  Kernel release on macOS 26 is "25.x.x" (XNU versioning is offset by one).
"""

from __future__ import annotations

import platform
import subprocess
import sys
from dataclasses import dataclass
from typing import Literal

# ---------------------------------------------------------------------------
# CheckResult
# ---------------------------------------------------------------------------

Status = Literal["ok", "warn", "fail"]


@dataclass(frozen=True)
class CheckResult:
    """Result of a single system check."""

    name: str
    status: Status
    detail: str

    def is_ok(self) -> bool:
        return self.status == "ok"

    def is_fail(self) -> bool:
        return self.status == "fail"


# ---------------------------------------------------------------------------
# Individual checks
# ---------------------------------------------------------------------------

def check_python_version() -> CheckResult:
    """Require Python ≥ 3.12."""
    vi = sys.version_info
    # Use index access so monkeypatch can substitute a plain tuple in tests.
    major, minor, micro = vi[0], vi[1], vi[2]
    version_str = f"{major}.{minor}.{micro}"
    if (major, minor) >= (3, 12):
        return CheckResult(
            name="Python version",
            status="ok",
            detail=f"Python {version_str}",
        )
    return CheckResult(
        name="Python version",
        status="fail",
        detail=f"Python {version_str} — requires ≥ 3.12",
    )


def check_uv() -> CheckResult:
    """Require `uv` to be on PATH."""
    try:
        result = subprocess.run(
            ["uv", "--version"],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except FileNotFoundError:
        return CheckResult(
            name="uv",
            status="fail",
            detail="uv not found — install from https://docs.astral.sh/uv/",
        )
    except subprocess.TimeoutExpired:
        return CheckResult(name="uv", status="fail", detail="uv --version timed out")

    if result.returncode == 0:
        version = result.stdout.strip().split("\n")[0]
        return CheckResult(name="uv", status="ok", detail=version)

    return CheckResult(name="uv", status="fail", detail=result.stderr.strip() or "uv returned non-zero")


def _is_macos_26_or_later() -> bool:
    """Return True when running on macOS 26+ (kernel release starts with '25.')."""
    if platform.system() != "Darwin":
        return False
    release = platform.release()  # e.g. "25.0.0" on macOS 26
    try:
        major = int(release.split(".")[0])
        return major >= 25
    except (ValueError, IndexError):
        return False


def _probe_runtime(cmd: list[str]) -> bool:
    """Return True if the given command exits 0 within 10 s."""
    try:
        result = subprocess.run(cmd, capture_output=True, timeout=10)
        return result.returncode == 0
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        return False


def check_container_runtime() -> CheckResult:
    """Check for a working OCI container runtime.

    Strategy:
    - Try `docker info` first (cross-platform).
    - On macOS 26+, also try `container info` as an alternative.
    - Warn (not fail) if neither is available — container runtime is only
      required for local development; Confluent Cloud runs fully serverless.
    """
    docker_ok = _probe_runtime(["docker", "info"])
    if docker_ok:
        return CheckResult(name="Container runtime", status="ok", detail="docker info succeeded")

    if _is_macos_26_or_later():
        container_ok = _probe_runtime(["container", "info"])
        if container_ok:
            return CheckResult(
                name="Container runtime",
                status="ok",
                detail="container info succeeded (macOS 26+ native runtime)",
            )
        return CheckResult(
            name="Container runtime",
            status="warn",
            detail="Neither `docker` nor `container` is running — required only for local dev",
        )

    return CheckResult(
        name="Container runtime",
        status="warn",
        detail="`docker info` failed — required only for local dev; Docker Desktop may not be running",
    )


# ---------------------------------------------------------------------------
# Runner — extend this list to add new checks
# ---------------------------------------------------------------------------

def run_system_checks() -> list[CheckResult]:
    """Run all system checks and return results in order."""
    return [
        check_python_version(),
        check_uv(),
        check_container_runtime(),
    ]
