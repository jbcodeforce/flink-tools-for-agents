"""Unit tests for tools.setup.report."""

from __future__ import annotations

from io import StringIO

from rich.console import Console

from tools.setup.report import print_report, worst_status
from tools.setup.system_checks import CheckResult


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _console() -> tuple[Console, StringIO]:
    """Return a Console backed by a StringIO for output capture."""
    buf = StringIO()
    console = Console(file=buf, highlight=False, markup=True)
    return console, buf


def _ok(name: str = "check", detail: str = "fine") -> CheckResult:
    return CheckResult(name=name, status="ok", detail=detail)


def _warn(name: str = "check", detail: str = "maybe") -> CheckResult:
    return CheckResult(name=name, status="warn", detail=detail)


def _fail(name: str = "check", detail: str = "broken") -> CheckResult:
    return CheckResult(name=name, status="fail", detail=detail)


# ---------------------------------------------------------------------------
# worst_status
# ---------------------------------------------------------------------------

class TestWorstStatus:
    def test_empty_list_returns_ok(self):
        assert worst_status([]) == "ok"

    def test_single_ok(self):
        assert worst_status([_ok()]) == "ok"

    def test_single_warn(self):
        assert worst_status([_warn()]) == "warn"

    def test_single_fail(self):
        assert worst_status([_fail()]) == "fail"

    def test_fail_beats_warn_and_ok(self):
        assert worst_status([_ok(), _warn(), _fail()]) == "fail"

    def test_warn_beats_ok(self):
        assert worst_status([_ok(), _ok(), _warn()]) == "warn"

    def test_all_ok_returns_ok(self):
        assert worst_status([_ok(), _ok(), _ok()]) == "ok"

    def test_all_fail_returns_fail(self):
        assert worst_status([_fail(), _fail()]) == "fail"

    def test_precedence_fail_gt_warn_gt_ok(self):
        results = [_ok("a"), _fail("b"), _warn("c")]
        assert worst_status(results) == "fail"


# ---------------------------------------------------------------------------
# print_report
# ---------------------------------------------------------------------------

class TestPrintReport:
    def test_prints_check_names(self):
        console, buf = _console()
        results = [_ok("Python version", "3.12.0"), _fail("terraform", "not found")]
        print_report(results, console=console)
        output = buf.getvalue()
        assert "Python version" in output
        assert "terraform" in output

    def test_prints_detail_strings(self):
        console, buf = _console()
        results = [_ok("uv", "uv 0.5.1")]
        print_report(results, console=console)
        assert "uv 0.5.1" in buf.getvalue()

    def test_all_ok_message(self):
        console, buf = _console()
        print_report([_ok("a"), _ok("b")], console=console)
        assert "All checks passed" in buf.getvalue()

    def test_warn_message(self):
        console, buf = _console()
        print_report([_ok("a"), _warn("b")], console=console)
        assert "warnings" in buf.getvalue().lower()

    def test_fail_message(self):
        console, buf = _console()
        print_report([_ok("a"), _fail("b")], console=console)
        assert "failed" in buf.getvalue().lower()

    def test_empty_results_prints_all_ok(self):
        console, buf = _console()
        print_report([], console=console)
        assert "All checks passed" in buf.getvalue()

    def test_multiple_results_all_present(self):
        console, buf = _console()
        results = [
            _ok("Python version", "3.12.0"),
            _ok("uv", "uv 0.5.1"),
            _warn("Container runtime", "docker not running"),
            _ok("CONFLUENT_CLOUD_API_KEY", "set"),
            _ok("CONFLUENT_CLOUD_API_SECRET", "set"),
            _fail("terraform", "not found"),
        ]
        print_report(results, console=console)
        output = buf.getvalue()
        assert "Python version" in output
        assert "terraform" in output
        assert "Container runtime" in output
        assert "failed" in output.lower()

    def test_uses_stdout_when_no_console_passed(self):
        """Should not raise when called without explicit console."""
        results = [_ok("x", "y")]
        print_report(results)  # just must not raise
