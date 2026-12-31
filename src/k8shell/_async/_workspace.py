from __future__ import annotations

import json
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping, Sequence
from contextlib import aclosing
from types import TracebackType
from typing import TYPE_CHECKING, Any, AnyStr, Generic, Literal, Self, cast, overload
from urllib.parse import quote

import httpx

from .._errors import (
    APIError,
    CommandError,
    ConnectionLostError,
    NotFoundError,
    WaitTimeoutError,
    WorkspaceFailedError,
    agent_unreachable,
    is_temporary,
)
from .._exec import ExecDecoder, ExecOutput, ExecResult, command_line, exec_body
from .._sse import SSEDecoder
from ..types import WorkspaceDetails, WorkspaceListItem, WorkspaceStreamEvent
from ._util import cleanup, do_or_undo, sleep

if TYPE_CHECKING:
    from ._client import AsyncClient

POLL_INTERVAL = 1.0
AGENT_START_TIMEOUT = 15.0
AGENT_RETRY_INTERVAL = 0.2
# the server sends a comment every 15 seconds while a command has no output
EXEC_READ_TIMEOUT = 60.0
# statuses that a workspace doesn't leave by itself once its start has ended
FAILED = frozenset({"Error", "Failing", "Stopped", "Stopping", "Terminating"})

logger = logging.getLogger("k8shell")

EventCallback = Callable[[WorkspaceStreamEvent], object]


class AsyncAgent:
    """Requests to the agent in a workspace, for commands and files.

    A workspace that has just started can be ``Running`` a moment before its agent takes
    connections, so requests that didn't reach it are repeated for a while.
    """

    def __init__(self, client: AsyncClient) -> None:
        self._client = client
        self._starting_until = 0.0

    def started(self) -> None:
        self._starting_until = time.monotonic() + AGENT_START_TIMEOUT

    async def send(self, method: str, path: str, **options: Any) -> httpx.Response:
        while True:
            try:
                return await self._client._send(method, path, **options)
            except APIError as err:
                if time.monotonic() >= self._starting_until or not agent_unreachable(err):
                    raise
            await sleep(AGENT_RETRY_INTERVAL)


class AsyncWorkspaces:
    """The workspaces of an installation: ``client.workspaces``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def create(
        self,
        blueprint: str | None = None,
        *,
        repo: str | None = None,
        ref: str | None = None,
        cluster: str | None = None,
        namespace: str | None = None,
        workload: str | None = None,
        workload_kind: str | None = None,
        pod: str | None = None,
        username: str | None = None,
        wait: bool = True,
        timeout: float = 600,
        keep_on_error: bool = False,
        on_event: EventCallback | None = None,
    ) -> AsyncWorkspace:
        """Creates a workspace and waits until it runs.

        Give a ``blueprint``, or a ``repo`` as ``owner/name`` (with an optional ``ref``) for a
        workspace set up by the repository. ``cluster`` creates it in one of your clusters;
        ``namespace`` with ``workload`` adds it to a workload that already runs.

        A user has one workspace for each combination of these. Creating it again raises
        ``ConflictError`` when it runs, and starts it when it is stopped.

        Used in a ``with`` statement, the workspace is deleted at the end. It is also deleted
        when it doesn't start within ``timeout`` seconds, unless ``keep_on_error`` is set.
        Neither happens to a workspace that existed before.

        ``on_event`` is called with each event of the start, to show its progress.
        """
        user = username or await self._client.username()
        listed = await self.list(username=user)
        existing = {w.name for w in listed if w.status != "Terminating"}
        fields = {
            "username": user,
            "blueprint": blueprint,
            "repoRef": ref,
            "cluster": cluster,
            "namespace": namespace,
            "workloadName": workload,
            "workloadKind": workload_kind,
            "pod": pod,
        }
        if repo is not None:
            owner, slash, name = repo.rpartition("/")
            if not (slash and owner and name):
                raise ValueError(f"repo must be owner/name: {repo!r}")
            fields |= {"repoOwner": owner, "repoName": name}
        body = {k: v for k, v in fields.items() if v is not None}

        async def post() -> AsyncWorkspace:
            # the server first waits for a workspace of the same name that is being deleted
            response = await self._client._send("POST", "/workspaces", json=body, timeout=timeout)
            job = response.json()
            workspace = AsyncWorkspace(self._client, job["workspace"], job_id=job["jobId"])
            workspace.created = workspace.name not in existing
            return workspace

        async def undo(workspace: AsyncWorkspace) -> None:
            if workspace.created and not keep_on_error:
                await workspace._discard()

        deadline = time.monotonic() + timeout
        workspace = await do_or_undo(post, undo)
        if wait:
            try:
                await workspace.wait(deadline - time.monotonic(), on_event=on_event)
            except BaseException:
                await cleanup(lambda: undo(workspace))
                raise
        return workspace

    async def get(self, name: str) -> AsyncWorkspace:
        """The workspace with this name."""
        workspace = AsyncWorkspace(self._client, name)
        await workspace.refresh()
        return workspace

    async def list(
        self,
        *,
        all: bool = False,
        username: str | None = None,
        organization: str | None = None,
        blueprint: str | None = None,
    ) -> list[AsyncWorkspace]:
        """Your own workspaces, or with ``all`` every one you may see."""
        params = {
            "all": "true" if all else None,
            "username": username,
            "organization": organization,
            "blueprint": blueprint,
        }
        items: list[WorkspaceListItem] | None = await self._client.request(
            "GET", "/workspaces", params={k: v for k, v in params.items() if v is not None}
        )
        return [
            AsyncWorkspace(self._client, i["name"], info=cast(WorkspaceDetails, i))
            for i in items or []
        ]


class AsyncWorkspace:
    """A workspace: run commands with ``exec``, move files with ``files``."""

    def __init__(
        self,
        client: AsyncClient,
        name: str,
        *,
        info: WorkspaceDetails | None = None,
        job_id: str | None = None,
    ) -> None:
        self._client = client
        self._path = f"/workspaces/{quote(name, safe='')}"
        self._job_id = job_id
        self.name = name
        self.created = False
        """Whether ``create`` made it; a ``with`` statement deletes only such a workspace."""
        self.info = info
        """The workspace's details when they were last read; see ``refresh``."""
        self._agent = AsyncAgent(client)
        self.files = AsyncFiles(self._agent, self._path)

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.name} {self.status}>"

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self.created:
            await cleanup(self._discard)

    @property
    def status(self) -> str:
        """The status when it was last read, for example ``Running``."""
        return self.info["status"] if self.info else "Unknown"

    async def refresh(self) -> WorkspaceDetails:
        """Reads the workspace's details again."""
        self.info = info = cast(WorkspaceDetails, await self._client.request("GET", self._path))
        return info

    async def wait(self, timeout: float = 600, *, on_event: EventCallback | None = None) -> None:
        """Waits until the workspace runs."""
        deadline = time.monotonic() + timeout
        message = ""
        last_event = 0
        while True:
            if self._job_id is not None:
                try:
                    async with aclosing(self._events(self._job_id, last_event, deadline)) as events:
                        async for event in events:
                            last_event = event["id"]
                            if event.get("status") in FAILED:
                                message = event.get("message") or message
                            if on_event is not None:
                                on_event(event)
                    self._job_id = None
                except NotFoundError:
                    self._job_id = None  # it has ended a while ago; the status tells the rest
                except (httpx.TransportError, APIError) as err:
                    if not is_temporary(err):
                        raise
            try:
                await self.refresh()
            except NotFoundError:
                if self._job_id is None:
                    raise WorkspaceFailedError(
                        self.name, "NotFound", message or "it doesn't exist"
                    ) from None
            except (httpx.TransportError, APIError) as err:
                if not is_temporary(err) or time.monotonic() >= deadline:
                    raise
            else:
                if self.status == "Running":
                    self._job_id = None
                    self._agent.started()
                    return
                if self.status in FAILED and self._job_id is None:
                    info: dict[str, Any] = dict(self.info or {})
                    message = info.get("lastFailMessage") or info.get("message") or message
                    raise WorkspaceFailedError(self.name, self.status, message)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WaitTimeoutError(
                    f"workspace {self.name} doesn't run after {timeout:g} seconds ({self.status})"
                )
            await sleep(min(POLL_INTERVAL, remaining))

    async def _events(
        self, job_id: str, after: int, deadline: float
    ) -> AsyncGenerator[WorkspaceStreamEvent, None]:
        """The events of a start after the given one, until it has ended or the deadline."""
        response = await self._client._send(
            "GET",
            f"/jobs/{quote(job_id, safe='')}",
            headers={"Accept": "text/event-stream", "Last-Event-ID": str(after)},
            timeout=max(deadline - time.monotonic(), 0.1),
            stream=True,
        )
        try:
            decoder = SSEDecoder()
            async for chunk in response.aiter_bytes():
                for event in decoder.feed(chunk):
                    yield cast(WorkspaceStreamEvent, json.loads(event.data))
                if time.monotonic() >= deadline:
                    raise httpx.ReadTimeout("the deadline has passed")
        finally:
            await response.aclose()

    async def start(
        self, *, wait: bool = True, timeout: float = 600, on_event: EventCallback | None = None
    ) -> None:
        """Starts the stopped workspace and waits until it runs."""
        job = await self._client.request("POST", f"{self._path}/start")
        self._job_id = job["jobId"]
        if wait:
            await self.wait(timeout, on_event=on_event)

    async def stop(self) -> None:
        """Stops the workspace. ``start`` starts it again."""
        await self._client.request("DELETE", self._path)

    async def delete(self, *, timeout: float = 60) -> None:
        """Deletes the workspace.

        One that is still starting can't be deleted right away; ``timeout`` is how long to
        keep trying, in seconds.
        """
        deadline = time.monotonic() + timeout
        found = False
        while True:
            try:
                await self._client.request("DELETE", self._path, params={"delete": "true"})
                if self._job_id is None:
                    return
                # while the start runs, the server may accept the request and not follow it
                found = True
                if (await self.refresh())["status"] == "Terminating":
                    break
            except NotFoundError:
                if self._job_id is None:
                    raise
                if found:
                    break
            if time.monotonic() >= deadline:
                raise WaitTimeoutError(f"workspace {self.name} is still starting: not deleted")
            await sleep(POLL_INTERVAL)
        self._job_id = None

    async def _discard(self) -> None:
        try:
            await self.delete()
        except NotFoundError:
            pass
        except WaitTimeoutError as err:
            logger.warning("%s", err)

    @overload
    async def exec(
        self,
        command: str | Sequence[str],
        *,
        env: Mapping[str, str] | None = ...,
        cwd: str | None = ...,
        stdin: str | bytes | None = ...,
        timeout: float = ...,
        check: bool = ...,
        text: Literal[True] = ...,
        on_stdout: Callable[[str], object] | None = ...,
        on_stderr: Callable[[str], object] | None = ...,
    ) -> ExecResult[str]: ...

    @overload
    async def exec(
        self,
        command: str | Sequence[str],
        *,
        env: Mapping[str, str] | None = ...,
        cwd: str | None = ...,
        stdin: str | bytes | None = ...,
        timeout: float = ...,
        check: bool = ...,
        text: Literal[False],
        on_stdout: Callable[[bytes], object] | None = ...,
        on_stderr: Callable[[bytes], object] | None = ...,
    ) -> ExecResult[bytes]: ...

    async def exec(
        self,
        command: str | Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        stdin: str | bytes | None = None,
        timeout: float = 60,
        check: bool = False,
        text: bool = True,
        on_stdout: Callable[[Any], object] | None = None,
        on_stderr: Callable[[Any], object] | None = None,
    ) -> ExecResult[Any]:
        """Runs a command as the workspace's user and returns its result.

        A string is run by the user's shell; a list is one program with its arguments, which
        the shell leaves as they are. The command is stopped after ``timeout`` seconds (at most
        3600); the result then has ``timed_out`` set. With ``check``, a command that fails or
        times out raises ``CommandError``. ``text=False`` returns the output as bytes.
        ``on_stdout`` and ``on_stderr`` are called with the output while the command runs.
        """
        stream: AsyncExecStream[Any] = AsyncExecStream(
            self._agent, self._path, exec_body(command, env, cwd, stdin, timeout), text
        )
        async with stream:
            async for output in stream:
                callback = on_stdout if output.stream == "stdout" else on_stderr
                if callback is not None:
                    callback(output.data)
        result = stream.result
        if check and not result.ok:
            raise CommandError(command_line(command), result)
        return result

    @overload
    def exec_stream(
        self,
        command: str | Sequence[str],
        *,
        env: Mapping[str, str] | None = ...,
        cwd: str | None = ...,
        stdin: str | bytes | None = ...,
        timeout: float = ...,
        text: Literal[True] = ...,
    ) -> AsyncExecStream[str]: ...

    @overload
    def exec_stream(
        self,
        command: str | Sequence[str],
        *,
        env: Mapping[str, str] | None = ...,
        cwd: str | None = ...,
        stdin: str | bytes | None = ...,
        timeout: float = ...,
        text: Literal[False],
    ) -> AsyncExecStream[bytes]: ...

    def exec_stream(
        self,
        command: str | Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        stdin: str | bytes | None = None,
        timeout: float = 60,
        text: bool = True,
    ) -> AsyncExecStream[Any]:
        """Runs a command and gives its output while it runs.

        Use it in a ``with`` statement and iterate over it; ``result`` is set at the end.
        Leaving the ``with`` statement earlier stops the command.
        """
        return AsyncExecStream(
            self._agent, self._path, exec_body(command, env, cwd, stdin, timeout), text
        )


class AsyncExecStream(Generic[AnyStr]):
    """The output of a running command; see ``exec_stream``."""

    def __init__(self, agent: AsyncAgent, path: str, body: dict[str, Any], text: bool) -> None:
        self._agent = agent
        self._path = path
        self._body = body
        self._decoder: ExecDecoder[AnyStr] = ExecDecoder(text)
        self._response: httpx.Response | None = None

    async def __aenter__(self) -> Self:
        self._response = await self._agent.send(
            "POST",
            f"{self._path}/exec",
            json=self._body,
            headers={"Accept": "text/event-stream"},
            timeout=EXEC_READ_TIMEOUT,
            stream=True,
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._response is not None:
            await self._response.aclose()

    async def __aiter__(self) -> AsyncIterator[ExecOutput[AnyStr]]:
        if self._response is None:
            raise RuntimeError("use the stream in a with statement")
        events = SSEDecoder()
        try:
            async for chunk in self._response.aiter_bytes():
                for event in events.feed(chunk):
                    for output in self._decoder.feed(event):
                        yield output
        except httpx.TransportError as err:
            raise ConnectionLostError(f"the connection was lost: {err}") from err
        if self._decoder.result is None:
            raise ConnectionLostError("the connection ended before the command")

    @property
    def result(self) -> ExecResult[AnyStr]:
        """The command's result, with all of its output, once it has ended."""
        if self._decoder.result is None:
            raise RuntimeError("the command has not ended: read its output to the end first")
        return self._decoder.result


class AsyncFiles:
    """The files of a workspace: ``workspace.files``.

    A relative path starts at the user's home directory.
    """

    def __init__(self, agent: AsyncAgent, path: str) -> None:
        self._agent = agent
        self._path = f"{path}/files"

    async def read(self, path: str) -> bytes:
        """The content of a file."""
        response = await self._agent.send("GET", self._path, params={"path": path})
        return response.content

    async def read_text(self, path: str) -> str:
        """The content of a UTF-8 file."""
        return (await self.read(path)).decode()

    async def write(self, path: str, data: str | bytes) -> None:
        """Writes a file of up to 20 MB, replacing what it had."""
        await self._agent.send(
            "PUT",
            self._path,
            params={"path": path},
            content=data.encode() if isinstance(data, str) else data,
            headers={"Content-Type": "application/octet-stream"},
        )
