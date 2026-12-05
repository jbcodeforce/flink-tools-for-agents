"""Unit tests for tools.setup.prompt_helpers."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch, call

import pytest

from tools.setup.project_config import ProjectConfig, load_config
from tools.setup.prompt_helpers import (
    FIELD_PROMPTS,
    _missing_fields,
    _PROMPT_ORDER,
    fill_missing,
    prompt_missing,
)


# ---------------------------------------------------------------------------
# FIELD_PROMPTS catalogue
# ---------------------------------------------------------------------------

class TestFieldPrompts:
    def test_contains_all_four_fields(self):
        assert "confluent_org_id" in FIELD_PROMPTS
        assert "cloud_provider" in FIELD_PROMPTS
        assert "cloud_region" in FIELD_PROMPTS
        assert "cc_sa_env_mgr" in FIELD_PROMPTS

    def test_no_api_key_fields(self):
        """API key/secret are env-var pre-conditions, never prompted."""
        for key in FIELD_PROMPTS:
            assert "api_key" not in key
            assert "api_secret" not in key

    def test_values_are_label_secret_tuples(self):
        for field, (label, is_secret) in FIELD_PROMPTS.items():
            assert isinstance(label, str)
            assert len(label) > 0
            assert isinstance(is_secret, bool)

    def test_all_fields_are_non_secret(self):
        """None of the promptable fields are secrets."""
        for _, (_, is_secret) in FIELD_PROMPTS.items():
            assert is_secret is False

    def test_prompt_order_matches_field_prompts(self):
        assert set(_PROMPT_ORDER) == set(FIELD_PROMPTS.keys())


# ---------------------------------------------------------------------------
# _missing_fields helper
# ---------------------------------------------------------------------------

class TestMissingFields:
    def test_all_missing_when_empty_config(self):
        config = ProjectConfig(project_name="p")
        missing = _missing_fields(config)
        assert set(missing) == set(FIELD_PROMPTS.keys())

    def test_none_missing_when_all_set(self):
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-1",
            cloud_provider="AWS",
            cloud_region="us-west-2",
            cc_sa_env_mgr="sa-abc",
        )
        assert _missing_fields(config) == []

    def test_only_missing_field_returned(self):
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-1",
            cloud_provider="AWS",
            cloud_region=None,
            cc_sa_env_mgr="sa-abc",
        )
        missing = _missing_fields(config)
        assert missing == ["cloud_region"]

    def test_respects_prompt_order(self):
        config = ProjectConfig(project_name="p")
        missing = _missing_fields(config)
        # Order must match _PROMPT_ORDER (only the subset that is missing)
        expected_order = [f for f in _PROMPT_ORDER if f in missing]
        assert missing == expected_order


# ---------------------------------------------------------------------------
# prompt_missing
# ---------------------------------------------------------------------------

class TestPromptMissing:
    def test_returns_stripped_value(self):
        with patch("typer.prompt", return_value="  org-123  "):
            result = prompt_missing("confluent_org_id", "Organisation ID", False)
        assert result == "org-123"

    def test_re_prompts_on_empty_input(self):
        """Empty input → re-prompt until non-empty value given."""
        with patch("typer.prompt", side_effect=["", "   ", "org-123"]):
            result = prompt_missing("confluent_org_id", "Organisation ID", False)
        assert result == "org-123"

    def test_passes_hide_input_for_secrets(self):
        with patch("typer.prompt", return_value="secret") as mock_prompt:
            prompt_missing("some_secret", "Secret label", True)
        mock_prompt.assert_called_once_with("Secret label", hide_input=True)

    def test_passes_hide_input_false_for_non_secrets(self):
        with patch("typer.prompt", return_value="value") as mock_prompt:
            prompt_missing("cloud_provider", "Cloud provider", False)
        mock_prompt.assert_called_once_with("Cloud provider", hide_input=False)


# ---------------------------------------------------------------------------
# fill_missing
# ---------------------------------------------------------------------------

class TestFillMissing:
    def test_non_interactive_returns_missing_list(self, tmp_path):
        config = ProjectConfig(project_name="p")  # all 4 fields None
        updated, missing = fill_missing(config, tmp_path, non_interactive=True)
        assert set(missing) == set(FIELD_PROMPTS.keys())
        assert updated == config  # unchanged

    def test_non_interactive_no_prompts_issued(self, tmp_path):
        config = ProjectConfig(project_name="p")
        with patch("typer.prompt") as mock_prompt:
            fill_missing(config, tmp_path, non_interactive=True)
        mock_prompt.assert_not_called()

    def test_non_interactive_returns_empty_missing_when_complete(self, tmp_path):
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-1",
            cloud_provider="AWS",
            cloud_region="us-west-2",
            cc_sa_env_mgr="sa-abc",
        )
        updated, missing = fill_missing(config, tmp_path, non_interactive=True)
        assert missing == []

    def test_interactive_fills_all_missing(self, tmp_path):
        config = ProjectConfig(project_name="p")
        answers = ["org-123", "AWS", "us-west-2", "sa-abc"]
        with patch("typer.prompt", side_effect=answers), \
             patch("typer.confirm", return_value=False):  # decline existing env
            updated, missing = fill_missing(config, tmp_path, non_interactive=False)
        assert missing == []
        assert updated.confluent_org_id == "org-123"
        assert updated.cloud_provider == "AWS"
        assert updated.cloud_region == "us-west-2"
        assert updated.cc_sa_env_mgr == "sa-abc"

    def test_interactive_saves_after_each_answer(self, tmp_path):
        """Config must be persisted incrementally — not just at the end."""
        config = ProjectConfig(project_name="p")
        saved_states: list[ProjectConfig] = []

        original_save = __import__(
            "tools.setup.project_config", fromlist=["save_config"]
        ).save_config

        def capture_save(cfg, path):
            saved_states.append(cfg.model_copy())
            original_save(cfg, path)

        answers = ["org-123", "AWS", "us-west-2", "sa-abc"]
        with patch("typer.prompt", side_effect=answers), \
             patch("typer.confirm", return_value=False), \
             patch("tools.setup.prompt_helpers.save_config", side_effect=capture_save):
            fill_missing(config, tmp_path, non_interactive=False)

        # save_config called once per required answer + once for "declined" sentinel
        assert len(saved_states) >= 4
        # First save has only org_id set
        assert saved_states[0].confluent_org_id == "org-123"
        assert saved_states[0].cloud_provider is None
        # 4th save has all required fields set
        assert saved_states[3].cc_sa_env_mgr == "sa-abc"

    def test_interactive_only_prompts_missing_fields(self, tmp_path):
        """Already-set fields must NOT be prompted again."""
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-already-set",
            cloud_provider="GCP",
            cloud_region=None,
            cc_sa_env_mgr=None,
        )
        answers = ["eu-west1", "sa-xyz"]
        with patch("typer.prompt", side_effect=answers) as mock_prompt, \
             patch("typer.confirm", return_value=False):  # decline existing env
            updated, missing = fill_missing(config, tmp_path, non_interactive=False)

        assert mock_prompt.call_count == 2
        assert missing == []
        assert updated.confluent_org_id == "org-already-set"  # unchanged
        assert updated.cloud_provider == "GCP"               # unchanged
        assert updated.cloud_region == "eu-west1"
        assert updated.cc_sa_env_mgr == "sa-xyz"

    def test_no_prompts_when_config_complete(self, tmp_path):
        """When all required fields set and existing_env_id already answered, no prompts."""
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-1",
            cloud_provider="AWS",
            cloud_region="us-west-2",
            cc_sa_env_mgr="sa-abc",
            existing_env_id="",  # explicitly declined — no gate prompt shown
        )
        with patch("typer.prompt") as mock_prompt, \
             patch("typer.confirm") as mock_confirm:
            updated, missing = fill_missing(config, tmp_path, non_interactive=False)
        mock_prompt.assert_not_called()
        mock_confirm.assert_not_called()
        assert missing == []

    def test_persisted_yaml_readable_after_interactive(self, tmp_path):
        config = ProjectConfig(project_name="st-finance")
        answers = ["org-123", "AWS", "us-west-2", "sa-abc"]
        with patch("typer.prompt", side_effect=answers), \
             patch("typer.confirm", return_value=False):
            fill_missing(config, tmp_path, non_interactive=False)
        loaded = load_config(tmp_path)
        assert loaded.confluent_org_id == "org-123"
        assert loaded.cc_sa_env_mgr == "sa-abc"

    def test_existing_env_accepted_stores_ids(self, tmp_path):
        """When user confirms existing env, all three IDs are collected and saved."""
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-1",
            cloud_provider="AWS",
            cloud_region="us-west-2",
            cc_sa_env_mgr="sa-abc",
        )
        # confirm=True triggers env_id prompt; kafka/flink are optional (blank = None)
        with patch("typer.prompt", side_effect=["env-abc123", "", ""]), \
             patch("typer.confirm", return_value=True):
            updated, missing = fill_missing(config, tmp_path, non_interactive=False)

        assert missing == []
        assert updated.existing_env_id == "env-abc123"
        assert updated.existing_kafka_id is None
        assert updated.existing_flink_pool_id is None

    def test_existing_env_with_all_ids(self, tmp_path):
        """User provides env, kafka and flink pool IDs."""
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-1",
            cloud_provider="AWS",
            cloud_region="us-west-2",
            cc_sa_env_mgr="sa-abc",
        )
        with patch("typer.prompt", side_effect=["env-abc123", "lkc-xyz", "lfcp-123"]), \
             patch("typer.confirm", return_value=True):
            updated, _ = fill_missing(config, tmp_path, non_interactive=False)

        assert updated.existing_env_id == "env-abc123"
        assert updated.existing_kafka_id == "lkc-xyz"
        assert updated.existing_flink_pool_id == "lfcp-123"

    def test_existing_env_gate_skipped_when_already_answered(self, tmp_path):
        """Gate not shown again if existing_env_id already set (even as empty string)."""
        config = ProjectConfig(
            project_name="p",
            confluent_org_id="org-1",
            cloud_provider="AWS",
            cloud_region="us-west-2",
            cc_sa_env_mgr="sa-abc",
            existing_env_id="",  # declined on a previous run
        )
        with patch("typer.confirm") as mock_confirm:
            fill_missing(config, tmp_path, non_interactive=False)
        mock_confirm.assert_not_called()


class TestConfirmEnvFindings:
    def test_no_findings_returns_false(self):
        from tools.setup.prompt_helpers import confirm_env_findings
        assert confirm_env_findings([], non_interactive=False) is False

    def test_non_interactive_prints_and_accepts(self, capsys):
        from tools.setup.project_config import EnvFinding
        from tools.setup.prompt_helpers import confirm_env_findings
        f = [EnvFinding("cloud_region", "CLOUD_REGION", "us-west-2")]
        assert confirm_env_findings(f, non_interactive=True) is True
        assert "CLOUD_REGION" in capsys.readouterr().out

    def test_interactive_decline(self, monkeypatch):
        from tools.setup.project_config import EnvFinding
        from tools.setup.prompt_helpers import confirm_env_findings
        monkeypatch.setattr("typer.confirm", lambda *a, **k: False)
        f = [EnvFinding("cloud_region", "CLOUD_REGION", "us-west-2")]
        assert confirm_env_findings(f, non_interactive=False) is False
