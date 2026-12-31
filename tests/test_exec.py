from __future__ import annotations

import base64
import json
from collections.abc import Iterator

import httpx
import pytest

from fake import Body, FakeAPI, b64, exec_events, sse
from k8shell import APIError, AsyncClient, Client, CommandError, ConnectionLostError, Workspace
from k8shell._sse import SSEDecoder

EXEC = "POST /workspaces/jane-1/exec"


@pytest.fixture
def ws(client: Client) -> Iterator[Workspace]:
    yield client.workspaces.get("jane-1")


def test_result(ws: Workspace, api: FakeAPI) -> None:
    api.on(EXEC, exec_events(("stdout", {"data": b64("hi\n")}), exit_code=3))
    result = ws.exec("run", env={"A": "1"}, cwd="/x", stdin="in", timeout=1.2)
    assert (result.exit_code, result.stdout, result.stderr) == (3, "hi\n", "")
    assert (result.ok, result.duration, result.session_id) == (False, 1.5, "ex-1")
    body = json.loads(api.requests[-1].content)
    assert body == {
        "command": "run",
        "env": {"A": "1"},
        "workingDir": "/x",
        "stdin": b64("in"),
        "timeoutSeconds": 2,
        "encoding": "base64",
    }
    assert api.requests[-1].headers["Accept"] == "text/event-stream"


def test_list_is_quoted(ws: Workspace, api: FakeAPI) -> None:
    api.on(EXEC, exec_events())
    ws.exec(["echo", "it's", "$HOME"])
    assert json.loads(api.requests[-1].content)["command"] == """echo 'it'"'"'s' '$HOME'"""


def test_character_split_between_events(ws: Workspace, api: FakeAPI) -> None:
    raw = "ž\u2028".encode()
    parts = [("stdout", {"data": base64.b64encode(bytes([b])).decode()}) for b in raw]
    api.on(EXEC, exec_events(*parts), exec_events(*parts), exec_events(parts[0]))
    seen: list[str] = []
    assert ws.exec("x", on_stdout=seen.append).stdout == "ž\u2028"
    assert seen == ["ž", "\u2028"]
    assert ws.exec("x", text=False).stdout == raw
    assert ws.exec("x").stdout == "\ufffd"


def test_check(ws: Workspace, api: FakeAPI) -> None:
    api.on(EXEC, exec_events(("stderr", {"data": b64("bad")}), exit_code=1))
    with pytest.raises(CommandError, match="exited with 1: x") as caught:
        ws.exec("x", check=True)
    assert caught.value.result.stderr == "bad"
    api.on(EXEC, sse(("exit", {"exitCode": None, "timedOut": True, "durationMs": 1000})))
    with pytest.raises(CommandError, match="timed out"):
        ws.exec("x", check=True)


@pytest.mark.parametrize(
    "body",
    [
        Body(sse(("start", {"sessionId": "e"}))),
        Body(sse(("start", {"sessionId": "e"})), error=httpx.ReadError("reset")),
        Body(sse(("start", {"sessionId": "e"}), ("error", {"msg": "lost"}))),
    ],
)
def test_lost_connection(ws: Workspace, api: FakeAPI, body: Body) -> None:
    api.on(EXEC, body)
    with pytest.raises(ConnectionLostError):
        ws.exec("x")
    assert body.closed


def test_refused(ws: Workspace, api: FakeAPI) -> None:
    api.on(EXEC, (400, {"status": 400, "msg": "command is required"}))
    with pytest.raises(APIError, match="command is required"):
        ws.exec("")


def test_agent_that_is_still_starting(
    client: Client, api: FakeAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    refused = (503, {"msg": 'desc = "dial tcp 10.0.0.1:2822: connect: connection refused"'})
    no_sftp = (500, {"msg": "failed to create sftp client"})
    ws = client.workspaces.create("python")
    api.on(EXEC, refused, refused, exec_events())
    assert ws.exec("x").ok
    api.on("PUT /workspaces/jane-1/files", no_sftp, {})
    ws.files.write("a", "b")
    api.on(EXEC, (503, {"msg": "connection reset"}), exec_events())
    with pytest.raises(APIError, match="reset"):  # it may have run
        ws.exec("x")
    monkeypatch.setattr("k8shell._sync._workspace.AGENT_START_TIMEOUT", 0)
    ws.wait()
    api.on(EXEC, refused, exec_events())
    with pytest.raises(APIError, match="refused"):
        ws.exec("x")


async def test_stream(aclient: AsyncClient, api: FakeAPI) -> None:
    ws = await aclient.workspaces.get("jane-1")
    out = [("stdout", {"data": b64("a")}), ("stderr", {"data": b64("b")})]
    body = Body(exec_events(*out))
    api.on(EXEC, body, exec_events(*out))
    async with ws.exec_stream("x") as stream:
        async for part in stream:
            assert (part.stream, part.data) == ("stdout", "a")
            break
        with pytest.raises(RuntimeError, match="not ended"):
            _ = stream.result
    assert body.closed
    async with ws.exec_stream("x") as stream:
        assert [(p.stream, p.data) async for p in stream] == [("stdout", "a"), ("stderr", "b")]
    assert stream.result.stdout == "a"


def test_files(ws: Workspace, api: FakeAPI) -> None:
    files = "/workspaces/jane-1/files"
    api.on(f"PUT {files}", {"path": "a b", "bytesWritten": 2})
    ws.files.write("a b&c", "ž")
    assert api.calls("PUT") == [f"{files}?path=a+b%26c"]
    assert api.requests[-1].content == "ž".encode()
    api.on(f"GET {files}", "ž".encode())
    assert ws.files.read("a") == "ž".encode()
    assert ws.files.read_text("a") == "ž"


def test_sse_decoder() -> None:
    data = (
        b": keep-alive\n\nevent: x\r\ndata: a\r\ndata:b\r\n\r\ndata: \xe2\x80\xa8\n\nevent: y\n\n"
    )
    decoder = SSEDecoder()
    events = [e for i in range(len(data)) for e in decoder.feed(data[i : i + 1])]
    assert [(e.event, e.data) for e in events] == [("x", "a\nb"), ("message", "\u2028")]
