"""CLI-level happy-path tests for the kafka domain argparse CLIs (no live cluster)."""

import json

import pytest

from tools.kafka import register_schema, table_cleanup


def _run(module, monkeypatch, *argv):
    monkeypatch.setattr("sys.argv", ["prog", *argv])
    if module is register_schema:
        module.main(list(argv))
    else:
        module.main()


@pytest.fixture(autouse=True)
def _no_dotenv(monkeypatch):
    monkeypatch.setattr(register_schema, "load_dotenv_file", lambda *a, **k: None)
    monkeypatch.setattr(table_cleanup, "load_dotenv_file", lambda *a, **k: None)


def test_table_cleanup_list_writes_manifest(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(table_cleanup, "list_topics", lambda **k: ["orders", "_internal"])
    out = tmp_path / "drop.json"
    _run(table_cleanup, monkeypatch, "list", "--output", str(out))
    cap = capsys.readouterr()
    manifest = json.loads(out.read_text())
    assert [t["table"] for t in manifest["tables"]] == ["orders", "_internal"]
    assert json.loads(cap.out) == manifest
    assert "before running drop." in cap.err


def test_table_cleanup_list_dry_run(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(table_cleanup, "list_topics", lambda **k: ["orders"])
    out = tmp_path / "drop.json"
    _run(table_cleanup, monkeypatch, "list", "--output", str(out), "--dry-run")
    assert not out.exists()
    assert "dry-run: not written" in capsys.readouterr().err


def test_table_cleanup_drop_dry_run(tmp_path, monkeypatch, capsys):
    manifest = tmp_path / "m.json"
    manifest.write_text(json.dumps({"tables": [{"table": "orders", "drop": True}]}))
    _run(table_cleanup, monkeypatch, "drop", "--manifest", str(manifest), "--dry-run")
    assert "DROP TABLE IF EXISTS orders" in capsys.readouterr().out


def test_schema_list_writes_manifest(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(register_schema, "list_subjects", lambda: ["a-value", "b-value"])
    out = tmp_path / "schemas.json"
    _run(register_schema, monkeypatch, "list", "--output", str(out))
    cap = capsys.readouterr()
    manifest = json.loads(out.read_text())
    assert [s["subject"] for s in manifest["schemas"]] == ["a-value", "b-value"]
    assert "before running delete." in cap.err


def test_schema_list_dry_run(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(register_schema, "list_subjects", lambda: ["a-value"])
    out = tmp_path / "schemas.json"
    _run(register_schema, monkeypatch, "list", "--output", str(out), "--dry-run")
    assert not out.exists()
    assert "dry-run: not written" in capsys.readouterr().err


def test_schema_delete_dry_run(tmp_path, monkeypatch, capsys):
    manifest = tmp_path / "m.json"
    manifest.write_text(
        json.dumps({"schemas": [{"subject": "a-value", "delete": True},
                                {"subject": "b-value", "delete": False}]})
    )
    _run(register_schema, monkeypatch, "delete", "--manifest", str(manifest), "--dry-run")
    out = capsys.readouterr().out
    assert "DELETE SUBJECT a-value (soft)" in out
    assert "b-value" not in out


def test_schema_register(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        register_schema, "register_schema", lambda *a, **k: ("orders-value", 7, 1, "AVRO")
    )
    schema = tmp_path / "s.avsc"
    schema.write_text("{}")
    _run(register_schema, monkeypatch, "register", str(schema))
    out = capsys.readouterr().out
    assert "Subject: orders-value" in out
    assert "Schema id: 7" in out
