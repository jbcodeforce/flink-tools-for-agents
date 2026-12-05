"""Unit tests for tools.setup.project_scaffold."""

from __future__ import annotations

from tools.setup.project_config import ProjectConfig
from tools.setup.project_scaffold import GITIGNORE_ENTRIES, scaffold_project


def _cfg() -> ProjectConfig:
    return ProjectConfig(project_name="st-finance")


class TestScaffoldProject:
    def test_creates_folders_and_files(self, tmp_path):
        changed = scaffold_project(_cfg(), tmp_path)
        for rel in ("docs/index.md", "scripts/README.md", "pipelines/README.md",
                    "mkdocs.yml", ".gitignore"):
            assert (tmp_path / rel).is_file()
            assert rel in changed
        assert "site_name: st-finance" in (tmp_path / "mkdocs.yml").read_text()

    def test_idempotent_and_never_overwrites(self, tmp_path):
        scaffold_project(_cfg(), tmp_path)
        (tmp_path / "mkdocs.yml").write_text("site_name: custom\n")
        assert scaffold_project(_cfg(), tmp_path) == []
        assert (tmp_path / "mkdocs.yml").read_text() == "site_name: custom\n"

    def test_gitignore_appends_only_missing(self, tmp_path):
        (tmp_path / ".gitignore").write_text("node_modules/\n.env\n")
        scaffold_project(_cfg(), tmp_path)
        lines = (tmp_path / ".gitignore").read_text().splitlines()
        assert "node_modules/" in lines
        assert lines.count(".env") == 1
        assert all(e in lines for e in GITIGNORE_ENTRIES)
