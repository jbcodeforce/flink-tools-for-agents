"""
Project scaffold for setup-cli.

Responsibilities:
  - Create the docs/, scripts/ and pipelines/ folders in the project folder.
  - Write a starter mkdocs.yml, docs/index.md, and README.md placeholders.
  - Create or extend .gitignore with the entries every Streamhouse project needs.

Idempotent: existing files are never overwritten.  The only exception is
.gitignore, to which missing entries are appended.

Returns the list of paths created or modified (relative to project_dir) so the
caller can report them.
"""

from __future__ import annotations

from pathlib import Path

from tools.setup.project_config import ProjectConfig

# Entries required in every project .gitignore (secrets, state, build output).
GITIGNORE_ENTRIES: tuple[str, ...] = (
    ".env",
    ".venv/",
    "__pycache__/",
    "site/",
    "target/",
    "logs/",
    "IaC/**/.terraform/",
    "IaC/**/*.tfstate",
    "IaC/**/*.tfstate.*",
    "IaC/**/terraform.tfvars",
    "**/setup.yaml"
    ".DS_Store",
)

_FOLDERS: dict[str, str] = {
    "docs": "docs/index.md",
    "scripts": "scripts/README.md",
    "pipelines": "pipelines/README.md",
}


def _mkdocs_yml(project_name: str) -> str:
    return (
        f"site_name: {project_name}\n"
        "docs_dir: docs\n"
        "\n"
        "nav:\n"
        "  - Home: index.md\n"
        "\n"
        "theme:\n"
        "  name: material\n"
    )


def _docs_index(project_name: str) -> str:
    return (
        f"# {project_name}\n\n"
        "Streamhouse project on Confluent Cloud.\n\n"
        "Preview with `uv run mkdocs serve`.\n"
    )


def _folder_readme(folder: str, project_name: str) -> str:
    descriptions = {
        "scripts": "Helper scripts (deploy, teardown, data generation) for",
        "pipelines": "Flink SQL / dbt pipelines, one sub-folder per data product, for",
    }
    return f"# {folder}\n\n{descriptions[folder]} {project_name}.\n"


def _write_if_absent(path: Path, content: str) -> bool:
    if path.exists():
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return True


def _merge_gitignore(path: Path) -> bool:
    """Create .gitignore or append the entries it lacks; True if file changed."""
    existing = path.read_text().splitlines() if path.exists() else []
    present = {line.strip() for line in existing}
    missing = [e for e in GITIGNORE_ENTRIES if e not in present]
    if not missing:
        return False
    lines = existing + ([""] if existing and existing[-1].strip() else [])
    lines += ["# streamhouse setup-cli"] + missing
    path.write_text("\n".join(lines) + "\n")
    return True


def scaffold_project(config: ProjectConfig, project_dir: Path) -> list[str]:
    """Create the project skeleton; return relative paths created or modified."""
    name = config.project_name or project_dir.name
    changed: list[str] = []

    def record(path: Path, did_change: bool) -> None:
        if did_change:
            changed.append(str(path.relative_to(project_dir)))

    for folder, marker in _FOLDERS.items():
        (project_dir / folder).mkdir(parents=True, exist_ok=True)
        content = (
            _docs_index(name) if folder == "docs" else _folder_readme(folder, name)
        )
        record(project_dir / marker, _write_if_absent(project_dir / marker, content))

    mkdocs = project_dir / "mkdocs.yml"
    record(mkdocs, _write_if_absent(mkdocs, _mkdocs_yml(name)))

    gitignore = project_dir / ".gitignore"
    record(gitignore, _merge_gitignore(gitignore))

    return changed
