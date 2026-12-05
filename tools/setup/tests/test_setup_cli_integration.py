"""Integration tests for setup-cli (typer CliRunner end-to-end)."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from tools.setup.project_config import answers_path, load_config
from tools.setup.setup_cli import app

runner = CliRunner()

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

FIXTURE_DIR = Path(__file__).parent / "fixtures"


def _make_project_dir(tmp_path: Path, project_name: str = "test-project") -> Path:
    """Create a project dir under tmp_path with .streamhouse/setup.yaml from fixture."""
    project_dir = tmp_path / project_name
    yaml_path = answers_path(project_dir)
    yaml_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(FIXTURE_DIR / "full_setup.yaml", yaml_path)
    return project_dir


def _mock_subprocess_ok(cmd: list[str], **kwargs) -> MagicMock:
    """Return exit-0 for any subprocess call (terraform, docker, uv)."""
    result = MagicMock()
    result.returncode = 0
    result.stdout = f"mock ok for {cmd[0]}\n"
    result.stderr = ""
    return result


# ---------------------------------------------------------------------------
# Happy path: complete config, all checks mocked OK
# ---------------------------------------------------------------------------

class TestHappyPath:
    def test_exits_0_with_complete_config(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "fake-key")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "fake-secret")

        project_dir = _make_project_dir(tmp_path)

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir), \
             patch("subprocess.run", side_effect=_mock_subprocess_ok):
            result = runner.invoke(app, ["--project", "test-project", "--non-interactive"])

        assert result.exit_code == 0, result.output

    def test_report_contains_api_key_check(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "fake-key")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "fake-secret")

        project_dir = _make_project_dir(tmp_path)

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir), \
             patch("subprocess.run", side_effect=_mock_subprocess_ok):
            result = runner.invoke(app, ["--project", "test-project", "--non-interactive"])

        assert "CONFLUENT_CLOUD_API_KEY" in result.output

    def test_report_contains_terraform_check(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "fake-key")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "fake-secret")

        project_dir = _make_project_dir(tmp_path)

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir), \
             patch("subprocess.run", side_effect=_mock_subprocess_ok):
            result = runner.invoke(app, ["--project", "test-project", "--non-interactive"])

        assert "terraform" in result.output.lower()

    def test_terraform_tfvars_written(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "fake-key")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "fake-secret")

        project_dir = _make_project_dir(tmp_path)

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir), \
             patch("subprocess.run", side_effect=_mock_subprocess_ok):
            runner.invoke(app, ["--project", "test-project", "--non-interactive"])

        tfvars = project_dir / "IaC" / "ccloud" / "terraform.tfvars"
        assert tfvars.exists()
        content = tfvars.read_text()
        assert "org-abc123" in content

    def test_config_saved_to_streamhouse(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "fake-key")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "fake-secret")

        project_dir = _make_project_dir(tmp_path)

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir), \
             patch("subprocess.run", side_effect=_mock_subprocess_ok):
            runner.invoke(app, ["--project", "test-project", "--non-interactive"])

        loaded = load_config(project_dir)
        assert loaded.project_name == "test-project"
        assert loaded.confluent_org_id == "org-abc123"


# ---------------------------------------------------------------------------
# Missing API keys → exit 1 before running checks
# ---------------------------------------------------------------------------

class TestMissingApiKeys:
    def test_exits_1_when_api_key_missing(self, tmp_path, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_API_KEY", raising=False)
        monkeypatch.delenv("CONFLUENT_CLOUD_API_SECRET", raising=False)

        project_dir = _make_project_dir(tmp_path)

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir):
            result = runner.invoke(app, ["--project", "test-project", "--non-interactive"])

        assert result.exit_code == 1

    def test_error_message_names_missing_vars(self, tmp_path, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_API_KEY", raising=False)
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")

        project_dir = _make_project_dir(tmp_path)

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir):
            result = runner.invoke(app, ["--project", "test-project", "--non-interactive"])

        # Error message appears in combined output
        assert "CONFLUENT_CLOUD_API_KEY" in result.output


# ---------------------------------------------------------------------------
# Missing config fields in non-interactive mode → exit 1
# ---------------------------------------------------------------------------

class TestMissingConfigNonInteractive:
    def test_exits_1_with_incomplete_config(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "k")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")

        # Empty project dir — no setup.yaml
        project_dir = tmp_path / "empty-project"

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir), \
             patch("subprocess.run", side_effect=_mock_subprocess_ok):
            result = runner.invoke(app, ["--project", "empty-project", "--non-interactive"])

        assert result.exit_code == 1

    def test_org_id_seeded_from_env(self, tmp_path, monkeypatch):
        """confluent_org_id should be seeded from CONFLUENT_CLOUD_ORGANIZATION_ID."""
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "k")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "s")
        monkeypatch.setenv("CONFLUENT_CLOUD_ORGANIZATION_ID", "org-from-env")

        # Config with no org_id but all others set
        project_dir = tmp_path / "seeded-project"
        yaml_path = answers_path(project_dir)
        yaml_path.parent.mkdir(parents=True, exist_ok=True)
        yaml_path.write_text(
            "project_name: seeded-project\n"
            "cloud_provider: AWS\n"
            "cloud_region: us-west-2\n"
            "cc_sa_env_mgr: sa-abc\n"
        )

        with patch("tools.setup.setup_cli.default_project_dir", return_value=project_dir), \
             patch("subprocess.run", side_effect=_mock_subprocess_ok):
            result = runner.invoke(app, ["--project", "seeded-project", "--non-interactive"])

        assert result.exit_code == 0, result.output
        loaded = load_config(project_dir)
        assert loaded.confluent_org_id == "org-from-env"
