"""Writes the synchronous client, src/k8shell/_sync, from the asynchronous one, _async."""

from __future__ import annotations

import re
import sys
from pathlib import Path

from gen_format import ruff_format

SRC = Path(__file__).resolve().parent.parent / "src" / "k8shell"
FILES = ("_client.py", "_workspace.py")
HEADER = "# Generated from _async by scripts/gen_sync.py; don't edit.\n"

REPLACEMENTS = (
    (r"\basync (def|with|for)\b", r"\1"),
    (r"\bawait ", ""),
    (r"\bAsync(Client|Agent|Workspaces?|Files|ExecStream|Iterator)\b", r"\1"),
    (r"\bhttpx\.AsyncClient\b", "httpx.Client"),
    (r"\bAsyncGenerator\[(\w+), None\]", r"Generator[\1, None, None]"),
    (r"\bAsyncGenerator\b", "Generator"),
    (r"\b__a(enter|exit|iter)__\b", r"__\1__"),
    (r"\baclose\b", "close"),
    (r"\baread\b", "read"),
    (r"\baiter_bytes\b", "iter_bytes"),
    (r"\baclosing\b", "closing"),
)


def convert(text: str) -> str:
    for pattern, replacement in REPLACEMENTS:
        text = re.sub(pattern, replacement, text)
    return ruff_format(HEADER + text)


def main() -> None:
    for name in FILES:
        text = convert((SRC / "_async" / name).read_text())
        out = SRC / "_sync" / name
        if "--check" in sys.argv:
            if not out.exists() or out.read_text() != text:
                raise SystemExit(f"_sync/{name} is out of date: run python scripts/gen_sync.py")
        else:
            out.write_text(text)


if __name__ == "__main__":
    main()
