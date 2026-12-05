"""Unit tests for tools.setup.terraform_scaffold."""

from __future__ import annotations

from pathlib import Path

from tools.setup.project_config import ProjectConfig
from tools.setup.terraform_scaffold import (
    TEMPLATE_DIR,
    _slugify,
    generate_tfvars,
    scaffold_terraform,
)


# ---------------------------------------------------------------------------
# _slugify
# ---------------------------------------------------------------------------

class TestSlugify:
    def test_lowercase(self):
        assert _slugify("MyProject") == "myproject"

    def test_spaces_become_hyphens(self):
        assert _slugify("my project") == "my-project"

    def test_underscores_become_hyphens(self):
        assert _slugify("my_project") == "my-project"

    def test_consecutive_hyphens_collapsed(self):
        assert _slugify("my--project") == "my-project"

    def test_leading_trailing_hyphens_stripped(self):
        assert _slugify("-my-project-") == "my-project"

    def test_truncated_to_20(self):
        result = _slugify("a" * 30)
        assert len(result) <= 20

    def test_alphanumeric_unchanged(self):
        assert _slugify("st-finance") == "st-finance"

    def test_special_chars_removed(self):
        assert _slugify("my@project!") == "my-project"


# ---------------------------------------------------------------------------
# generate_tfvars
# ---------------------------------------------------------------------------

class TestGenerateTfvars:
    def test_contains_organization_id(self):
        config = ProjectConfig(project_name="st-finance", confluent_org_id="org-123")
        output = generate_tfvars(config)
        assert 'organization_id' in output
        assert '"org-123"' in output

    def test_prefix_derived_from_project_name(self):
        config = ProjectConfig(project_name="st-finance")
        output = generate_tfvars(config)
        assert '"st-finance"' in output

    def test_prefix_slugified(self):
        config = ProjectConfig(project_name="My Finance Project")
        output = generate_tfvars(config)
        assert '"my-finance-project"' in output

    def test_cc_sa_env_mgr_present(self):
        config = ProjectConfig(project_name="p", cc_sa_env_mgr="sa-abc123")
        output = generate_tfvars(config)
        assert '"sa-abc123"' in output

    def test_cloud_provider_default(self):
        config = ProjectConfig(project_name="p")
        output = generate_tfvars(config)
        assert '"AWS"' in output

    def test_cloud_provider_custom(self):
        config = ProjectConfig(project_name="p", cloud_provider="GCP")
        output = generate_tfvars(config)
        assert '"GCP"' in output

    def test_cloud_region_default(self):
        config = ProjectConfig(project_name="p")
        output = generate_tfvars(config)
        assert '"us-west-2"' in output

    def test_cloud_region_custom(self):
        config = ProjectConfig(project_name="p", cloud_region="eu-west-1")
        output = generate_tfvars(config)
        assert '"eu-west-1"' in output

    def test_header_comment(self):
        config = ProjectConfig(project_name="p")
        output = generate_tfvars(config)
        assert "# terraform.tfvars" in output
        assert "# Do NOT commit" in output

    def test_returns_string(self):
        config = ProjectConfig(project_name="p")
        assert isinstance(generate_tfvars(config), str)

    def test_no_existing_ids_when_none(self):
        """When existing_* fields are None or empty, they must not appear in tfvars."""
        config = ProjectConfig(project_name="p")
        output = generate_tfvars(config)
        assert "existing_env_id" not in output
        assert "existing_kafka_id" not in output
        assert "existing_flink_pool_id" not in output

    def test_existing_env_id_written_when_set(self):
        config = ProjectConfig(project_name="p", existing_env_id="env-abc123")
        output = generate_tfvars(config)
        assert 'existing_env_id' in output
        assert '"env-abc123"' in output

    def test_existing_kafka_id_written_when_set(self):
        config = ProjectConfig(project_name="p", existing_env_id="env-abc", existing_kafka_id="lkc-xyz")
        output = generate_tfvars(config)
        assert '"lkc-xyz"' in output

    def test_existing_flink_pool_written_when_set(self):
        config = ProjectConfig(project_name="p", existing_env_id="env-abc", existing_flink_pool_id="lfcp-123")
        output = generate_tfvars(config)
        assert '"lfcp-123"' in output

    def test_declined_sentinel_not_written(self):
        """Empty string for existing_env_id means 'declined' — must not appear in tfvars."""
        config = ProjectConfig(project_name="p", existing_env_id="")
        output = generate_tfvars(config)
        assert "existing_env_id" not in output


# ---------------------------------------------------------------------------
# scaffold_terraform
# ---------------------------------------------------------------------------

class TestScaffoldTerraform:
    def test_creates_iac_ccloud_dir(self, tmp_path):
        config = ProjectConfig(project_name="st-finance", confluent_org_id="org-123")
        scaffold_terraform(config, tmp_path)
        assert (tmp_path / "IaC" / "ccloud").is_dir()

    def test_copies_tf_files(self, tmp_path):
        config = ProjectConfig(project_name="st-finance")
        scaffold_terraform(config, tmp_path)
        dest = tmp_path / "IaC" / "ccloud"
        assert (dest / "provider.tf").exists()
        assert (dest / "variables.tf").exists()
        assert (dest / "kafka.tf").exists()
        assert (dest / "flink.tf").exists()
        assert (dest / "schema_registry.tf").exists()
        assert (dest / "outputs.tf").exists()

    def test_writes_terraform_tfvars(self, tmp_path):
        config = ProjectConfig(
            project_name="st-finance",
            confluent_org_id="org-abc",
            cc_sa_env_mgr="sa-xyz",
        )
        scaffold_terraform(config, tmp_path)
        tfvars = (tmp_path / "IaC" / "ccloud" / "terraform.tfvars").read_text()
        assert '"org-abc"' in tfvars
        assert '"sa-xyz"' in tfvars

    def test_idempotent_does_not_overwrite_tf_files(self, tmp_path):
        config = ProjectConfig(project_name="p")
        scaffold_terraform(config, tmp_path)
        # Modify a tf file
        modified = tmp_path / "IaC" / "ccloud" / "provider.tf"
        original_content = modified.read_text()
        modified.write_text("# modified\n")
        # Run again — should NOT overwrite because dir already exists
        scaffold_terraform(config, tmp_path)
        assert modified.read_text() == "# modified\n"

    def test_always_refreshes_tfvars(self, tmp_path):
        config1 = ProjectConfig(project_name="p", confluent_org_id="org-1")
        scaffold_terraform(config1, tmp_path)
        config2 = ProjectConfig(project_name="p", confluent_org_id="org-2")
        scaffold_terraform(config2, tmp_path)
        tfvars = (tmp_path / "IaC" / "ccloud" / "terraform.tfvars").read_text()
        assert '"org-2"' in tfvars

    def test_writes_tfvars_example(self, tmp_path):
        config = ProjectConfig(project_name="p")
        scaffold_terraform(config, tmp_path)
        assert (tmp_path / "IaC" / "ccloud" / "terraform.tfvars.example").exists()

    def test_template_dir_exists(self):
        assert TEMPLATE_DIR.is_dir()
        assert (TEMPLATE_DIR / "provider.tf").exists()
