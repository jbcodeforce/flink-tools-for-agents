"""Shared list-to-manifest emit flow for the kafka domain CLIs.

Framework-agnostic: no CLI framework imports, so argparse/Typer conversions
cannot affect this seam.
"""

from __future__ import annotations

import sys
from pathlib import Path


def emit_manifest(payload: str, output: Path, dry_run: bool, guidance: str) -> None:
    """Print the manifest payload, write it unless dry-run, then print guidance.

    The file holds the payload followed by a single trailing newline.
    Confirmation and guidance go to stderr; the payload goes to stdout.
    """
    if dry_run:
        print(payload)
        print(f"\n(dry-run: not written to {output})", file=sys.stderr)
        return

    path = output.resolve()
    path.write_text(payload.rstrip("\n") + "\n", encoding="utf-8")
    print(payload)
    print(f"\nWrote {path}", file=sys.stderr)
    print(guidance, file=sys.stderr)
