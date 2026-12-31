from __future__ import annotations

import base64
import codecs
import json
import math
import shlex
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, AnyStr, Generic, Literal, cast

from ._errors import ConnectionLostError
from ._sse import ServerSentEvent

StreamName = Literal["stdout", "stderr"]


@dataclass(frozen=True)
class ExecOutput(Generic[AnyStr]):
    """A part of a running command's output."""

    stream: StreamName
    data: AnyStr


@dataclass(frozen=True)
class ExecResult(Generic[AnyStr]):
    """A command that has ended.

    ``exit_code`` is ``None`` when the command was stopped, for example by its timeout.
    ``session_id`` is the command's session in k8shell, under which it may be recorded.
    """

    exit_code: int | None
    stdout: AnyStr
    stderr: AnyStr
    timed_out: bool
    duration: float
    session_id: str

    @property
    def ok(self) -> bool:
        return self.exit_code == 0


def command_line(command: str | Sequence[str]) -> str:
    """The shell command line: a string as it is, a list with each argument quoted."""
    return command if isinstance(command, str) else shlex.join(command)


def exec_body(
    command: str | Sequence[str],
    env: Mapping[str, str] | None,
    cwd: str | None,
    stdin: str | bytes | None,
    timeout: float,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "command": command_line(command),
        "timeoutSeconds": math.ceil(timeout),
        # any bytes arrive unchanged; text is decoded here
        "encoding": "base64",
    }
    if env:
        body["env"] = dict(env)
    if cwd:
        body["workingDir"] = cwd
    if stdin:
        raw = stdin.encode() if isinstance(stdin, str) else stdin
        body["stdin"] = base64.b64encode(raw).decode()
    return body


class ExecDecoder(Generic[AnyStr]):
    """Turns the events of a command into output and, at the end, its result."""

    def __init__(self, text: bool) -> None:
        self._text = text
        self._decoders = {
            name: codecs.getincrementaldecoder("utf-8")("replace") for name in ("stdout", "stderr")
        }
        self._parts: dict[str, list[AnyStr]] = {"stdout": [], "stderr": []}
        self._session_id = ""
        self.result: ExecResult[AnyStr] | None = None

    def feed(self, event: ServerSentEvent) -> list[ExecOutput[AnyStr]]:
        data = json.loads(event.data)
        if event.event == "start":
            self._session_id = data.get("sessionId", "")
        elif event.event in ("stdout", "stderr"):
            return self._output(
                cast(StreamName, event.event), base64.b64decode(data["data"]), final=False
            )
        elif event.event == "error":
            raise ConnectionLostError(data.get("msg") or "the connection to the workspace was lost")
        elif event.event == "exit":
            rest = self._output("stdout", b"", final=True) + self._output("stderr", b"", final=True)
            empty = cast(AnyStr, "" if self._text else b"")
            self.result = ExecResult(
                exit_code=data.get("exitCode"),
                stdout=empty.join(self._parts["stdout"]),
                stderr=empty.join(self._parts["stderr"]),
                timed_out=bool(data.get("timedOut")),
                duration=data.get("durationMs", 0) / 1000,
                session_id=self._session_id,
            )
            return rest
        return []

    def _output(self, name: StreamName, raw: bytes, final: bool) -> list[ExecOutput[AnyStr]]:
        data = cast(AnyStr, self._decoders[name].decode(raw, final) if self._text else raw)
        if not data:
            return []
        self._parts[name].append(data)
        return [ExecOutput(name, data)]
