"""
Rich report for setup-cli.

Renders a coloured checklist table to stdout and provides a helper to
compute the worst status across all results (used as the CLI exit code).

Status precedence (highest → lowest):
  fail > warn > ok
"""

from __future__ import annotations

from rich.console import Console
from rich.table import Table

from tools.setup.system_checks import CheckResult, Status

# ---------------------------------------------------------------------------
# Status display helpers
# ---------------------------------------------------------------------------

_STATUS_ICON: dict[Status, str] = {
    "ok":   "[bold green]✓[/bold green]",
    "warn": "[bold yellow]⚠[/bold yellow]",
    "fail": "[bold red]✗[/bold red]",
}

_STATUS_STYLE: dict[Status, str] = {
    "ok":   "green",
    "warn": "yellow",
    "fail": "red",
}

_STATUS_RANK: dict[Status, int] = {"ok": 0, "warn": 1, "fail": 2}

# ---------------------------------------------------------------------------
# worst_status
# ---------------------------------------------------------------------------

def worst_status(results: list[CheckResult]) -> Status:
    """Return the highest-severity status across all results.

    Precedence: fail > warn > ok.
    Returns "ok" for an empty list.
    """
    if not results:
        return "ok"
    return max(results, key=lambda r: _STATUS_RANK[r.status]).status


# ---------------------------------------------------------------------------
# print_report
# ---------------------------------------------------------------------------

def print_report(
    results: list[CheckResult],
    console: Console | None = None,
) -> None:
    """Print a coloured Rich table of all check results to stdout.

    Args:
        results: List of CheckResult from system and credential checks.
        console: Optional Rich Console (defaults to stdout).  Pass a Console
                 backed by StringIO in tests to capture output.
    """
    if console is None:
        console = Console()

    table = Table(show_header=True, header_style="bold", box=None, padding=(0, 1))
    table.add_column("", style="", no_wrap=True, width=3)   # icon
    table.add_column("Check", style="bold", no_wrap=True)
    table.add_column("Detail", style="dim")

    for result in results:
        icon = _STATUS_ICON[result.status]
        style = _STATUS_STYLE[result.status]
        table.add_row(
            icon,
            f"[{style}]{result.name}[/{style}]",
            result.detail,
        )

    console.print()
    console.print(table)

    overall = worst_status(results)
    if overall == "ok":
        console.print("[bold green]All checks passed — ready to run Terraform.[/bold green]")
    elif overall == "warn":
        console.print("[bold yellow]Setup complete with warnings — review before running Terraform.[/bold yellow]")
    else:
        console.print("[bold red]One or more checks failed — fix the issues above before continuing.[/bold red]")
    console.print()
