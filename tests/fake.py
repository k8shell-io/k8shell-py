"""A small k8shell API for the tests, behind an httpx transport."""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any

import httpx

Handler = Callable[[httpx.Request], httpx.Response]


def sse(*events: tuple[str, dict[str, Any]]) -> bytes:
    return b"".join(f"event: {n}\ndata: {json.dumps(d)}\n\n".encode() for n, d in events)


def b64(data: str | bytes) -> str:
    return base64.b64encode(data.encode() if isinstance(data, str) else data).decode()


def exec_events(*events: tuple[str, dict[str, Any]], exit_code: int = 0) -> bytes:
    end = {"exitCode": exit_code, "timedOut": False, "durationMs": 1500}
    return sse(("start", {"sessionId": "ex-1"}), *events, ("exit", end))


class Body(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A response body in chunks, which may break, and which remembers that it was closed."""

    def __init__(self, *chunks: bytes, error: Exception | None = None) -> None:
        self.chunks = chunks
        self.error = error
        self.closed = False

    def __iter__(self) -> Iterator[bytes]:
        yield from self.chunks
        if self.error:
            raise self.error

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self:
            yield chunk

    def close(self) -> None:
        self.closed = True

    async def aclose(self) -> None:
        self.closed = True


class FakeAPI:
    """Answers by "METHOD path"; a list of answers is used up one by one, the last one stays."""

    def __init__(self) -> None:
        self.obeys = True  # a deleted workspace is Terminating
        self.requests: list[httpx.Request] = []
        self.routes: dict[str, list[Any]] = {
            "GET /me/profile": [{"username": "jane"}],
            "GET /workspaces": [[]],
            "POST /workspaces": [(202, {"workspace": "jane-1", "jobId": "j1", "monitorUrl": ""})],
            "POST /workspaces/jane-1/start": [(202, {"workspace": "jane-1", "jobId": "j2"})],
            "GET /jobs/j1": [sse(("message", {"id": 1, "type": "status", "status": "Starting"}))],
            "GET /workspaces/jane-1": [{"name": "jane-1", "status": "Running"}],
            "DELETE /workspaces/jane-1": [{}],
        }

    def on(self, route: str, *answers: Any) -> None:
        self.routes[route] = list(answers)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.method == "DELETE" and self.obeys:
            self.on("GET /workspaces/jane-1", {"name": "jane-1", "status": "Terminating"})
        route = f"{request.method} {request.url.path.removeprefix('/api/v1')}"
        answers = self.routes.get(route)
        if not answers:
            return httpx.Response(404, json={"status": 404, "msg": f"no route {route}"})
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, bytes):
            return httpx.Response(200, stream=Body(answer))
        if isinstance(answer, httpx.SyncByteStream):
            return httpx.Response(200, stream=answer)
        status, data = answer if isinstance(answer, tuple) else (200, answer)
        return httpx.Response(status, json=data)

    async def slowly(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            await asyncio.sleep(0.05)
        return self(request)

    def calls(self, method: str) -> list[str]:
        return [
            r.url.raw_path.decode().removeprefix("/api/v1")
            for r in self.requests
            if r.method == method
        ]
