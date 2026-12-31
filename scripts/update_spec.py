"""Copies the API's description from an installation (K8SHELL_URL) to spec/openapi.json.

With --check it only says whether they differ. Run scripts/gen_types.py afterwards.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import httpx

OUT = Path(__file__).resolve().parent.parent / "spec" / "openapi.json"


def main() -> None:
    response = httpx.get(os.environ["K8SHELL_URL"].rstrip("/") + "/api/v1/openapi")
    response.raise_for_status()
    text = json.dumps(response.json(), indent=1, sort_keys=True, ensure_ascii=False) + "\n"
    if "--check" not in sys.argv:
        OUT.write_text(text)
    elif OUT.read_text() != text:
        raise SystemExit("spec/openapi.json differs from the installation's API")


if __name__ == "__main__":
    main()
