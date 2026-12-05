"""Unit tests for tools.setup.credential_checks."""

from __future__ import annotations

import subprocess
from unittest.mock import MagicMock, patch

from tools.setup.credential_checks import (
    check_confluent_api_keys,
    check_terraform,
    run_credential_checks,
)
from tools.setup.system_checks import CheckResult


# ---------------------------------------------------------------------------
# check_confluent_api_keys
# ---------------------------------------------------------------------------

class TestCheckConfluentApiKeys:
    def test_ok_when_both_set(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "mykey")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "mysecret")
        results = check_confluent_api_keys()
        assert len(results) == 2
        assert all(r.status == "ok" for r in results)

    def test_fail_when_key_missing(self, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_API_KEY", raising=False)
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "mysecret")
        results = check_confluent_api_keys()
        by_name = {r.name: r for r in results}
        assert by_name["CONFLUENT_CLOUD_API_KEY"].status == "fail"
        assert by_name["CONFLUENT_CLOUD_API_SECRET"].status == "ok"

    def test_fail_when_secret_missing(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "mykey")
        monkeypatch.delenv("CONFLUENT_CLOUD_API_SECRET", raising=False)
        results = check_confluent_api_keys()
        by_name = {r.name: r for r in results}
        assert by_name["CONFLUENT_CLOUD_API_KEY"].status == "ok"
        assert by_name["CONFLUENT_CLOUD_API_SECRET"].status == "fail"

    def test_fail_when_both_missing(self, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_API_KEY", raising=False)
        monkeypatch.delenv("CONFLUENT_CLOUD_API_SECRET", raising=False)
        results = check_confluent_api_keys()
        assert all(r.status == "fail" for r in results)

    def test_fail_when_key_is_whitespace(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "   ")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "mysecret")
        results = check_confluent_api_keys()
        by_name = {r.name: r for r in results}
        assert by_name["CONFLUENT_CLOUD_API_KEY"].status == "fail"

    def test_returns_check_results(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "k")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")
        results = check_confluent_api_keys()
        assert all(isinstance(r, CheckResult) for r in results)

    def test_names_match_env_var_names(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "k")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")
        results = check_confluent_api_keys()
        names = {r.name for r in results}
        assert "CONFLUENT_CLOUD_API_KEY" in names
        assert "CONFLUENT_CLOUD_API_SECRET" in names


# ---------------------------------------------------------------------------
# check_terraform
# ---------------------------------------------------------------------------

class TestCheckTerraform:
    def test_ok_when_terraform_present(self):
        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = "Terraform v1.9.0\non linux_amd64\n"
        with patch("subprocess.run", return_value=mock_result):
            result = check_terraform()
        assert result.name == "terraform"
        assert result.status == "ok"
        assert "Terraform v1.9.0" in result.detail

    def test_fail_when_terraform_not_found(self):
        with patch("subprocess.run", side_effect=FileNotFoundError):
            result = check_terraform()
        assert result.status == "fail"
        assert "not found" in result.detail.lower()

    def test_fail_when_terraform_times_out(self):
        with patch("subprocess.run", side_effect=subprocess.TimeoutExpired(["terraform"], 15)):
            result = check_terraform()
        assert result.status == "fail"
        assert "timed out" in result.detail.lower()

    def test_fail_when_terraform_returns_nonzero(self):
        mock_result = MagicMock()
        mock_result.returncode = 1
        mock_result.stdout = ""
        mock_result.stderr = "some error"
        with patch("subprocess.run", return_value=mock_result):
            result = check_terraform()
        assert result.status == "fail"


# ---------------------------------------------------------------------------
# run_credential_checks
# ---------------------------------------------------------------------------

class TestRunCredentialChecks:
    def test_returns_list_of_check_results(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "k")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")
        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = "Terraform v1.9.0\n"
        with patch("subprocess.run", return_value=mock_result):
            results = run_credential_checks()
        assert isinstance(results, list)
        assert all(isinstance(r, CheckResult) for r in results)

    def test_includes_api_key_and_terraform_checks(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "k")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")
        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = "Terraform v1.9.0\n"
        with patch("subprocess.run", return_value=mock_result):
            results = run_credential_checks()
        names = {r.name for r in results}
        assert "CONFLUENT_CLOUD_API_KEY" in names
        assert "CONFLUENT_CLOUD_API_SECRET" in names
        assert "terraform" in names

    def test_minimum_three_checks(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "k")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")
        with patch("subprocess.run", side_effect=FileNotFoundError):
            results = run_credential_checks()
        assert len(results) >= 3
