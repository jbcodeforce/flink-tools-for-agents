"""Unit tests for tools.setup.project_config."""

from __future__ import annotations

from pathlib import Path

import yaml

from tools.setup.project_config import (
    REQUIRED_ENV_VARS,
    ProjectConfig,
    answers_path,
    default_project_dir,
    ensure_project_dirs,
    load_config,
    missing_required_env_vars,
    org_id_from_env,
    save_config,
)


# ---------------------------------------------------------------------------
# default_project_dir
# ---------------------------------------------------------------------------

class TestDefaultProjectDir:
    def test_returns_path_object(self):
        result = default_project_dir("st-finance")
        assert isinstance(result, Path)

    def test_project_name_is_last_component(self):
        result = default_project_dir("st-finance")
        assert result.name == "st-finance"

    def test_sibling_of_repo_root(self):
        result = default_project_dir("st-finance")
        # __file__ = tools/setup/tests/test_project_config.py
        # parents[4] = parent of repo root
        repo_parent = Path(__file__).resolve().parents[4]
        assert result.parent == repo_parent

    def test_different_project_names(self):
        a = default_project_dir("project-a")
        b = default_project_dir("project-b")
        assert a != b
        assert a.parent == b.parent


# ---------------------------------------------------------------------------
# answers_path
# ---------------------------------------------------------------------------

class TestAnswersPath:
    def test_nested_under_streamhouse(self, tmp_path):
        result = answers_path(tmp_path)
        assert result == tmp_path / ".streamhouse" / "setup.yaml"

    def test_filename_is_setup_yaml(self, tmp_path):
        assert answers_path(tmp_path).name == "setup.yaml"


# ---------------------------------------------------------------------------
# ensure_project_dirs
# ---------------------------------------------------------------------------

class TestEnsureProjectDirs:
    def test_creates_streamhouse_dir(self, tmp_path):
        project_dir = tmp_path / "st-finance"
        ensure_project_dirs(project_dir)
        assert (project_dir / ".streamhouse").is_dir()

    def test_idempotent(self, tmp_path):
        project_dir = tmp_path / "st-finance"
        ensure_project_dirs(project_dir)
        ensure_project_dirs(project_dir)  # second call must not raise
        assert (project_dir / ".streamhouse").is_dir()


# ---------------------------------------------------------------------------
# org_id_from_env
# ---------------------------------------------------------------------------

class TestOrgIdFromEnv:
    def test_returns_none_when_no_vars_set(self, monkeypatch):
        for var in ("CONFLUENT_CLOUD_ORGANIZATION_ID", "ORGANIZATION_ID", "ORG_ID", "FLINK_ORG_ID"):
            monkeypatch.delenv(var, raising=False)
        assert org_id_from_env() is None

    def test_reads_confluent_cloud_organization_id(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_ORGANIZATION_ID", "org-abc123")
        assert org_id_from_env() == "org-abc123"

    def test_reads_organization_id_fallback(self, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_ORGANIZATION_ID", raising=False)
        monkeypatch.setenv("ORGANIZATION_ID", "org-fallback")
        assert org_id_from_env() == "org-fallback"

    def test_reads_org_id_fallback(self, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_ORGANIZATION_ID", raising=False)
        monkeypatch.delenv("ORGANIZATION_ID", raising=False)
        monkeypatch.setenv("ORG_ID", "org-short")
        assert org_id_from_env() == "org-short"

    def test_priority_confluent_cloud_wins(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_ORGANIZATION_ID", "primary")
        monkeypatch.setenv("ORGANIZATION_ID", "secondary")
        assert org_id_from_env() == "primary"

    def test_ignores_empty_string(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_ORGANIZATION_ID", "  ")
        monkeypatch.delenv("ORGANIZATION_ID", raising=False)
        monkeypatch.delenv("ORG_ID", raising=False)
        monkeypatch.delenv("FLINK_ORG_ID", raising=False)
        assert org_id_from_env() is None


# ---------------------------------------------------------------------------
# missing_required_env_vars
# ---------------------------------------------------------------------------

class TestMissingRequiredEnvVars:
    def test_returns_empty_when_both_set(self, monkeypatch):
        monkeypatch.setenv("CONFLUENT_CLOUD_API_KEY", "key")
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "secret")
        assert missing_required_env_vars() == []

    def test_returns_missing_key(self, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_API_KEY", raising=False)
        monkeypatch.setenv("CONFLUENT_CLOUD_API_SECRET", "secret")
        missing = missing_required_env_vars()
        assert "CONFLUENT_CLOUD_API_KEY" in missing
        assert "CONFLUENT_CLOUD_API_SECRET" not in missing

    def test_returns_both_when_neither_set(self, monkeypatch):
        monkeypatch.delenv("CONFLUENT_CLOUD_API_KEY", raising=False)
        monkeypatch.delenv("CONFLUENT_CLOUD_API_SECRET", raising=False)
        missing = missing_required_env_vars()
        assert set(missing) == {"CONFLUENT_CLOUD_API_KEY", "CONFLUENT_CLOUD_API_SECRET"}

    def test_required_env_vars_constant(self):
        assert "CONFLUENT_CLOUD_API_KEY" in REQUIRED_ENV_VARS
        assert "CONFLUENT_CLOUD_API_SECRET" in REQUIRED_ENV_VARS


# ---------------------------------------------------------------------------
# save_config / load_config round-trip
# ---------------------------------------------------------------------------

class TestRoundTrip:
    def test_save_creates_file(self, tmp_path):
        config = ProjectConfig(project_name="st-finance")
        save_config(config, tmp_path)
        assert answers_path(tmp_path).exists()

    def test_save_creates_missing_dirs(self, tmp_path):
        project_dir = tmp_path / "nested" / "st-finance"
        config = ProjectConfig(project_name="st-finance")
        save_config(config, project_dir)
        assert answers_path(project_dir).exists()

    def test_load_returns_empty_when_missing(self, tmp_path):
        config = load_config(tmp_path / "nonexistent")
        assert isinstance(config, ProjectConfig)
        assert config.project_name == ""
        assert config.confluent_org_id is None

    def test_round_trip_preserves_all_fields(self, tmp_path):
        original = ProjectConfig(
            project_name="st-finance",
            confluent_org_id="org-abc123",
            cloud_provider="AWS",
            cloud_region="us-west-2",
            cc_sa_env_mgr="sa-abc123",
        )
        save_config(original, tmp_path)
        loaded = load_config(tmp_path)
        assert loaded == original

    def test_new_terraform_fields_default_to_none(self):
        config = ProjectConfig(project_name="minimal")
        assert config.cloud_provider is None
        assert config.cloud_region is None
        assert config.cc_sa_env_mgr is None

    def test_round_trip_with_none_org_id(self, tmp_path):
        original = ProjectConfig(project_name="minimal")
        save_config(original, tmp_path)
        loaded = load_config(tmp_path)
        assert loaded.project_name == "minimal"
        assert loaded.confluent_org_id is None

    def test_yaml_file_is_human_readable(self, tmp_path):
        config = ProjectConfig(project_name="st-finance", confluent_org_id="org-abc")
        save_config(config, tmp_path)
        raw = answers_path(tmp_path).read_text()
        data = yaml.safe_load(raw)
        assert data["project_name"] == "st-finance"
        assert data["confluent_org_id"] == "org-abc"

    def test_load_ignores_unknown_keys(self, tmp_path):
        """Extra keys in YAML (e.g. from future versions) should not raise."""
        path = answers_path(tmp_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("project_name: st-finance\nunknown_future_field: value\n")
        config = load_config(tmp_path)
        assert config.project_name == "st-finance"

    def test_load_handles_empty_yaml(self, tmp_path):
        path = answers_path(tmp_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("")
        config = load_config(tmp_path)
        assert config.project_name == ""


# ---------------------------------------------------------------------------
# seed_from_env
# ---------------------------------------------------------------------------

class TestSeedFromEnv:
    _ENV = {
        "CLOUD_PROVIDER": "aws",
        "CLOUD_REGION": "eu-west-1",
        "ENVIRONMENT_ID": "env-1",
        "PRINCIPAL_ID": "sa-1",
        "KAFKA_CLUSTER_ID": "lkc-1",
        "FLINK_COMPUTE_POOL_ID": "lfcp-1",
    }

    def test_seeds_all_unset_fields(self, monkeypatch):
        from tools.setup.project_config import ProjectConfig, seed_from_env
        for k, v in self._ENV.items():
            monkeypatch.setenv(k, v)
        cfg = seed_from_env(ProjectConfig())
        assert cfg.cloud_provider == "AWS"
        assert cfg.cloud_region == "eu-west-1"
        assert cfg.existing_env_id == "env-1"
        assert cfg.cc_sa_env_mgr == "sa-1"
        assert cfg.existing_kafka_id == "lkc-1"
        assert cfg.existing_flink_pool_id == "lfcp-1"

    def test_yaml_value_wins_but_declined_env_is_overridden(self, monkeypatch):
        from tools.setup.project_config import ProjectConfig, seed_from_env
        for k, v in self._ENV.items():
            monkeypatch.setenv(k, v)
        cfg = seed_from_env(ProjectConfig(cloud_region="us-east-1", existing_env_id=""))
        assert cfg.cloud_region == "us-east-1"
        assert cfg.existing_env_id == "env-1"
