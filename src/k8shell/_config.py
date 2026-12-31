from __future__ import annotations

import os
from importlib.metadata import PackageNotFoundError, version

import httpx

from ._errors import K8shellError

API_PREFIX = "/api/v1"

try:
    __version__ = version("k8shell")
except PackageNotFoundError:  # run from a source tree that isn't installed
    __version__ = "0"


def resolve(url: str | None, token: str | None) -> tuple[str, dict[str, str]]:
    """The API's base URL and the headers of every request."""
    url = url or os.environ.get("K8SHELL_URL")
    token = token or os.environ.get("K8SHELL_TOKEN")
    if not url:
        raise K8shellError("no URL: pass url or set K8SHELL_URL")
    if not token:
        raise K8shellError("no token: pass token or set K8SHELL_TOKEN")
    if not url.startswith(("https://", "http://")):
        raise K8shellError(f"the URL must start with https:// or http://: {url}")
    base = url.rstrip("/").removesuffix(API_PREFIX) + API_PREFIX
    return base, {
        "Authorization": f"Bearer {token.strip()}",
        "User-Agent": f"k8shell-py/{__version__}",
    }


def timeouts(seconds: float) -> httpx.Timeout:
    return httpx.Timeout(seconds, connect=min(seconds, 10.0))
