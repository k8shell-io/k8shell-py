from __future__ import annotations

from collections.abc import Mapping
from types import TracebackType
from typing import Any, Self

import httpx

from .._config import resolve, timeouts
from .._errors import error_from_response
from ._workspace import AsyncWorkspaces


class AsyncClient:
    """A connection to a k8shell installation.

    ``url`` and ``token`` default to the environment variables ``K8SHELL_URL`` and
    ``K8SHELL_TOKEN``. ``username`` is the user whose workspaces are created; it defaults to
    the token's own user. ``timeout`` is for single requests, in seconds; commands and
    waiting for a workspace have timeouts of their own. Pass ``http_client`` to set up
    proxies or certificates; it is closed with the client.
    """

    def __init__(
        self,
        url: str | None = None,
        token: str | None = None,
        *,
        username: str | None = None,
        timeout: float = 60,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base, self._headers = resolve(url, token)
        self._timeout = timeouts(timeout)
        self._username = username
        self._http = http_client or httpx.AsyncClient()
        self.workspaces = AsyncWorkspaces(self)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def username(self) -> str:
        """The user the client creates workspaces for."""
        if self._username is None:
            self._username = str((await self.request("GET", "/me/profile"))["username"])
        return self._username

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        """Calls any endpoint of the API and returns its JSON.

        ``path`` is relative to ``/api/v1``, for example ``/blueprints``. The objects are
        described in ``k8shell.types``.
        """
        response = await self._send(method, path, json=json, params=params)
        return response.json() if response.content else None

    async def _send(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        content: bytes | None = None,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        stream: bool = False,
    ) -> httpx.Response:
        """Sends a request. A streamed response must be closed by the caller."""
        request = self._http.build_request(
            method,
            self._base + "/" + path.lstrip("/"),
            json=json,
            content=content,
            params=params,
            headers={**self._headers, **(headers or {})},
            timeout=self._timeout if timeout is None else timeouts(timeout),
        )
        response = await self._http.send(request, stream=stream, follow_redirects=method == "GET")
        if response.is_success:
            return response
        try:
            body = await response.aread()
        finally:
            await response.aclose()
        raise error_from_response(response.status_code, body, response.reason_phrase)
