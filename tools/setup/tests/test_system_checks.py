"""Unit tests for tools.setup.system_checks."""

from __future__ import annotations

import subprocess
import sys
from unittest.mock import MagicMock, patch

from tools.setup.system_checks import (
    CheckResult,
    check_container_runtime,
    check_python_version,
    check_uv,
    run_system_checks,
    _is_macos_26_or_later,
    _probe_runtime,
)


# ---------------------------------------------------------------------------
# CheckResult dataclass
# ---------------------------------------------------------------------------

class TestCheckResult:
    def test_is_ok_true(self):
        r = CheckResult(name="x", status="ok", detail="fine")
        assert r.is_ok() is True
        assert r.is_fail() is False

    def test_is_fail_true(self):
        r = CheckResult(name="x", status="fail", detail="broken")
        assert r.is_ok() is False
        assert r.is_fail() is True

    def test_warn_is_neither_ok_nor_fail(self):
        r = CheckResult(name="x", status="warn", detail="meh")
        assert r.is_ok() is False
        assert r.is_fail() is False

    def test_frozen(self):
        r = CheckResult(name="x", status="ok", detail="fine")
        try:
            r.name = "y"  # type: ignore[misc]
            assert False, "should have raised"
        except (AttributeError, TypeError):
            pass


# ---------------------------------------------------------------------------
# check_python_version
# ---------------------------------------------------------------------------

class TestCheckPythonVersion:
    def test_ok_on_current_interpreter(self):
        # The test suite itself requires 3.12, so this must pass.
        result = check_python_version()
        assert result.name == "Python version"
        assert result.status == "ok"
        assert "3." in result.detail

    def test_fail_on_old_version(self, monkeypatch):
        monkeypatch.setattr(sys, "version_info", (3, 11, 0, "final", 0))
        result = check_python_version()
        assert result.status == "fail"
        assert "3.11" in result.detail

    def test_ok_on_exactly_312(self, monkeypatch):
        monkeypatch.setattr(sys, "version_info", (3, 12, 0, "final", 0))
        result = check_python_version()
        assert result.status == "ok"

    def test_ok_on_313(self, monkeypatch):
        monkeypatch.setattr(sys, "version_info", (3, 13, 1, "final", 0))
        result = check_python_version()
        assert result.status == "ok"


# ---------------------------------------------------------------------------
# check_uv
# ---------------------------------------------------------------------------

class TestCheckUv:
    def test_ok_when_uv_present(self):
        # uv is required by this project; it must be on PATH in the test env.
        result = check_uv()
        assert result.name == "uv"
        assert result.status == "ok"
        assert "uv" in result.detail.lower()

    def test_fail_when_uv_not_found(self):
        with patch("subprocess.run", side_effect=FileNotFoundError):
            result = check_uv()
        assert result.status == "fail"
        assert "not found" in result.detail.lower()

    def test_fail_when_uv_times_out(self):
        with patch("subprocess.run", side_effect=subprocess.TimeoutExpired(["uv"], 10)):
            result = check_uv()
        assert result.status == "fail"
        assert "timed out" in result.detail.lower()

    def test_fail_when_uv_returns_nonzero(self):
        mock_result = MagicMock()
        mock_result.returncode = 1
        mock_result.stdout = ""
        mock_result.stderr = "some error"
        with patch("subprocess.run", return_value=mock_result):
            result = check_uv()
        assert result.status == "fail"

    def test_detail_contains_version_string(self):
        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = "uv 0.5.1 (abc123 2024-01-01)\n"
        with patch("subprocess.run", return_value=mock_result):
            result = check_uv()
        assert result.status == "ok"
        assert "uv 0.5.1" in result.detail


# ---------------------------------------------------------------------------
# _is_macos_26_or_later
# ---------------------------------------------------------------------------

class TestIsMacos26OrLater:
    def test_false_on_linux(self):
        with patch("platform.system", return_value="Linux"):
            assert _is_macos_26_or_later() is False

    def test_false_on_windows(self):
        with patch("platform.system", return_value="Windows"):
            assert _is_macos_26_or_later() is False

    def test_false_on_macos_24(self):
        with patch("platform.system", return_value="Darwin"), \
             patch("platform.release", return_value="23.6.0"):
            assert _is_macos_26_or_later() is False

    def test_true_on_macos_26(self):
        with patch("platform.system", return_value="Darwin"), \
             patch("platform.release", return_value="25.0.0"):
            assert _is_macos_26_or_later() is True

    def test_true_on_macos_27(self):
        with patch("platform.system", return_value="Darwin"), \
             patch("platform.release", return_value="26.1.0"):
            assert _is_macos_26_or_later() is True

    def test_false_on_malformed_release(self):
        with patch("platform.system", return_value="Darwin"), \
             patch("platform.release", return_value="bad-release"):
            assert _is_macos_26_or_later() is False


# ---------------------------------------------------------------------------
# _probe_runtime
# ---------------------------------------------------------------------------

class TestProbeRuntime:
    def test_returns_true_on_zero_exit(self):
        mock_result = MagicMock()
        mock_result.returncode = 0
        with patch("subprocess.run", return_value=mock_result):
            assert _probe_runtime(["docker", "info"]) is True

    def test_returns_false_on_nonzero_exit(self):
        mock_result = MagicMock()
        mock_result.returncode = 1
        with patch("subprocess.run", return_value=mock_result):
            assert _probe_runtime(["docker", "info"]) is False

    def test_returns_false_on_file_not_found(self):
        with patch("subprocess.run", side_effect=FileNotFoundError):
            assert _probe_runtime(["nosuchcmd"]) is False

    def test_returns_false_on_timeout(self):
        with patch("subprocess.run", side_effect=subprocess.TimeoutExpired(["cmd"], 10)):
            assert _probe_runtime(["cmd"]) is False


# ---------------------------------------------------------------------------
# check_container_runtime
# ---------------------------------------------------------------------------

class TestCheckContainerRuntime:
    def test_ok_when_docker_works(self):
        with patch("tools.setup.system_checks._probe_runtime", return_value=True):
            result = check_container_runtime()
        assert result.status == "ok"
        assert "docker" in result.detail.lower()

    def test_ok_when_docker_fails_but_container_works_on_macos26(self):
        def probe_side_effect(cmd):
            return cmd[0] == "container"

        with patch("tools.setup.system_checks._probe_runtime", side_effect=probe_side_effect), \
             patch("tools.setup.system_checks._is_macos_26_or_later", return_value=True):
            result = check_container_runtime()
        assert result.status == "ok"
        assert "container" in result.detail.lower()

    def test_warn_when_nothing_works_on_macos26(self):
        with patch("tools.setup.system_checks._probe_runtime", return_value=False), \
             patch("tools.setup.system_checks._is_macos_26_or_later", return_value=True):
            result = check_container_runtime()
        assert result.status == "warn"

    def test_warn_when_docker_fails_on_non_macos26(self):
        with patch("tools.setup.system_checks._probe_runtime", return_value=False), \
             patch("tools.setup.system_checks._is_macos_26_or_later", return_value=False):
            result = check_container_runtime()
        assert result.status == "warn"
        assert "docker" in result.detail.lower()

    def test_does_not_try_container_cmd_on_non_macos26(self):
        called_cmds = []

        def probe_side_effect(cmd):
            called_cmds.append(cmd[0])
            return False

        with patch("tools.setup.system_checks._probe_runtime", side_effect=probe_side_effect), \
             patch("tools.setup.system_checks._is_macos_26_or_later", return_value=False):
            check_container_runtime()

        assert "container" not in called_cmds


# ---------------------------------------------------------------------------
# run_system_checks
# ---------------------------------------------------------------------------

class TestRunSystemChecks:
    def test_returns_list_of_check_results(self):
        results = run_system_checks()
        assert isinstance(results, list)
        assert all(isinstance(r, CheckResult) for r in results)

    def test_includes_python_uv_and_container(self):
        results = run_system_checks()
        names = [r.name for r in results]
        assert "Python version" in names
        assert "uv" in names
        assert "Container runtime" in names

    def test_minimum_three_checks(self):
        assert len(run_system_checks()) >= 3
