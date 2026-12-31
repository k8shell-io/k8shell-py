from __future__ import annotations

import subprocess
import sys


def ruff_format(source: str) -> str:
    """Sorts the imports and formats generated code as ruff wants it."""
    for args in (["check", "--select", "I", "--fix", "--quiet"], ["format"]):
        command = [sys.executable, "-m", "ruff", *args, "--stdin-filename", "src/k8shell/x.py", "-"]
        source = subprocess.run(
            command, input=source, capture_output=True, text=True, check=True
        ).stdout
    return source
