from tools.kafka.manifest_flow import emit_manifest

PAYLOAD = '{\n  "items": []\n}'
GUIDANCE = "Edit the manifest before running delete."


def test_emit_writes_file_and_prints(tmp_path, capsys):
    out = tmp_path / "m.json"
    emit_manifest(PAYLOAD, out, dry_run=False, guidance=GUIDANCE)
    cap = capsys.readouterr()
    assert out.read_text(encoding="utf-8") == PAYLOAD + "\n"
    assert cap.out == PAYLOAD + "\n"
    assert f"Wrote {out.resolve()}" in cap.err
    assert cap.err.rstrip().endswith(GUIDANCE)


def test_emit_dry_run_writes_nothing(tmp_path, capsys):
    out = tmp_path / "m.json"
    emit_manifest(PAYLOAD, out, dry_run=True, guidance=GUIDANCE)
    cap = capsys.readouterr()
    assert not out.exists()
    assert cap.out == PAYLOAD + "\n"
    assert "dry-run: not written" in cap.err
    assert GUIDANCE not in cap.err
