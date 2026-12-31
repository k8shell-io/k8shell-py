from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._exec import ExecResult


class K8shellError(Exception):
    """The base of every error the SDK raises itself."""


class APIError(K8shellError):
    """The API refused a request, or failed.

    ``status`` is the HTTP status, ``message`` the server's message and ``code`` a
    machine-readable reason, such as ``limit_reached``, when the server gives one.
    """

    def __init__(self, status: int, message: str, code: str | None = None) -> None:
        super().__init__(f"{message} (HTTP {status})")
        self.status = status
        self.message = message
        self.code = code


class AuthenticationError(APIError):
    """The token is missing, wrong or expired (401)."""


class PermissionDeniedError(APIError):
    """A policy or the token's scopes don't allow the request (403)."""


class NotFoundError(APIError):
    """What the request names doesn't exist (404)."""


class ConflictError(APIError):
    """The workspace exists already, or doesn't fit into a quota or limit (409)."""


class ConnectionLostError(K8shellError):
    """The connection broke while a command ran. The command may still have had effects."""


class WorkspaceFailedError(K8shellError):
    """The workspace could not be started. ``status`` is its last status."""

    def __init__(self, name: str, status: str, message: str) -> None:
        super().__init__(f"workspace {name} failed to start: {message or status}")
        self.name = name
        self.status = status


class WaitTimeoutError(K8shellError, TimeoutError):
    """The workspace didn't reach the expected state in time."""


class CommandError(K8shellError):
    """A command run with ``check=True`` failed. ``result`` has its output."""

    def __init__(self, command: str, result: ExecResult[Any]) -> None:
        reason = "timed out" if result.timed_out else f"exited with {result.exit_code}"
        super().__init__(f"command {reason}: {command}")
        self.command = command
        self.result = result


_BY_STATUS: dict[int, type[APIError]] = {
    401: AuthenticationError,
    403: PermissionDeniedError,
    404: NotFoundError,
    409: ConflictError,
}


def error_from_response(status: int, body: bytes, reason: str) -> APIError:
    message, code = "", None
    try:
        data = json.loads(body)
    except ValueError:
        data = None
    if isinstance(data, dict):
        message = str(data.get("msg") or "")
        code = data.get("code")
    return _BY_STATUS.get(status, APIError)(status, message or reason or "request failed", code)


def is_temporary(error: Exception) -> bool:
    """Whether the same request may work a moment later: no connection, or a server error."""
    return error.status >= 500 if isinstance(error, APIError) else True


def agent_unreachable(error: APIError) -> bool:
    """Whether the API server could not connect to the workspace, so that nothing has run."""
    return (error.status == 503 and "connection refused" in error.message) or (
        error.status == 500 and error.message == "failed to create sftp client"
    )
