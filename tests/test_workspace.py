from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from fake import Body, FakeAPI, sse
from k8shell import (
    APIError,
    AsyncClient,
    Client,
    ConflictError,
    NotFoundError,
    WaitTimeoutError,
    WorkspaceFailedError,
)

GONE = (404, {"status": 404, "msg": "Workspace not found"})
DELETED = ["/workspaces/jane-1?delete=true"]


def status(name: str, **info: Any) -> dict[str, Any]:
    return {"name": "jane-1", "status": name, **info}


async def test_create_and_delete(aclient: AsyncClient, api: FakeAPI) -> None:
    api.on("GET /workspaces/jane-1", GONE, status("Starting"), status("Running"))
    api.on("GET /jobs/j1", httpx.ReadError("x"), sse(("message", {"id": 1, "type": "status"})))
    async with await aclient.workspaces.create("python") as ws:
        assert (ws.name, ws.status, ws.created) == ("jane-1", "Running", True)
        assert api.calls("DELETE") == []
    assert api.calls("DELETE") == DELETED
    post = next(r for r in api.requests if r.method == "POST")
    assert json.loads(post.content) == {"username": "jane", "blueprint": "python"}


def test_create_and_delete_sync(client: Client, api: FakeAPI) -> None:
    with pytest.raises(ZeroDivisionError), client.workspaces.create("python") as ws:
        assert ws.status == "Running"
        raise ZeroDivisionError
    assert api.calls("DELETE") == DELETED


def test_all_fields(client: Client, api: FakeAPI) -> None:
    client.workspaces.create(
        repo="acme/shop", ref="main", cluster="tc-1", username="joe", wait=False
    )
    client.workspaces.create(namespace="shop", workload="db", workload_kind="sts", wait=False)
    bodies = [json.loads(r.content) for r in api.requests if r.method == "POST"]
    assert bodies == [
        {
            "username": "joe",
            "repoOwner": "acme",
            "repoName": "shop",
            "repoRef": "main",
            "cluster": "tc-1",
        },
        {"username": "jane", "namespace": "shop", "workloadName": "db", "workloadKind": "sts"},
    ]
    with pytest.raises(ValueError, match="owner/name"):
        client.workspaces.create(repo="shop")


def test_existing_workspace_is_never_deleted(client: Client, api: FakeAPI) -> None:
    api.on("GET /workspaces", [status("Stopped")])
    with client.workspaces.create("python") as ws:
        assert not ws.created
    with client.workspaces.get("jane-1"):
        pass
    api.on("GET /workspaces/jane-1", status("Error"))
    with pytest.raises(WorkspaceFailedError):
        client.workspaces.create("python")
    assert api.calls("DELETE") == []


def test_workspace_being_deleted_is_not_an_existing_one(client: Client, api: FakeAPI) -> None:
    api.on("GET /workspaces", [status("Terminating")])
    with client.workspaces.create("python") as ws:
        assert ws.created
    assert api.calls("DELETE") == DELETED


def test_already_running(client: Client, api: FakeAPI) -> None:
    api.on("POST /workspaces", (409, {"status": 409, "msg": "exists"}))
    with pytest.raises(ConflictError):
        client.workspaces.create("python")
    assert api.calls("DELETE") == []


def test_failed_start(client: Client, api: FakeAPI) -> None:
    api.on("GET /workspaces/jane-1", status("Failing", lastFailMessage="image not found"))
    with pytest.raises(WorkspaceFailedError, match="image not found") as caught:
        client.workspaces.create("python")
    assert (caught.value.name, caught.value.status) == ("jane-1", "Failing")
    assert api.calls("DELETE") == DELETED
    with pytest.raises(WorkspaceFailedError):
        client.workspaces.create("python", keep_on_error=True)
    assert api.calls("DELETE") == DELETED


def test_failed_before_there_was_a_pod(client: Client, api: FakeAPI) -> None:
    failed = {"id": 2, "type": "status", "status": "Error", "message": "no room"}
    api.on("GET /jobs/j1", sse(("message", failed)))
    api.on("GET /workspaces/jane-1", GONE)
    api.on("DELETE /workspaces/jane-1", GONE)
    with pytest.raises(WorkspaceFailedError, match="no room"):
        client.workspaces.create("python")


async def test_timeout(aclient: AsyncClient, api: FakeAPI) -> None:
    api.on("GET /workspaces/jane-1", status("Starting"))
    with pytest.raises(WaitTimeoutError, match="Starting") as caught:
        await aclient.workspaces.create("python", timeout=0.02)
    assert isinstance(caught.value, TimeoutError)
    assert api.calls("DELETE") == DELETED


async def test_cancelled_start_is_cleaned_up(aclient: AsyncClient, api: FakeAPI) -> None:
    api.on("GET /workspaces/jane-1", status("Starting"))
    task = asyncio.create_task(aclient.workspaces.create("python"))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert api.calls("DELETE") == DELETED


async def test_cancelled_request_is_cleaned_up(api: FakeAPI) -> None:
    http = httpx.AsyncClient(transport=httpx.MockTransport(api.slowly))
    async with AsyncClient("https://k8s.test", "t", http_client=http) as client:
        task = asyncio.create_task(client.workspaces.create("python"))
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert api.calls("POST") == ["/workspaces"]
    assert api.calls("DELETE") == DELETED


def test_delete_while_starting(client: Client, api: FakeAPI) -> None:
    api.obeys = False
    ws = client.workspaces.create("python", wait=False)
    api.on("DELETE /workspaces/jane-1", GONE, {}, {})  # no pod yet, accepted but not done, done
    api.on("GET /workspaces/jane-1", status("Starting"), status("Terminating"))
    ws.delete()
    assert api.calls("DELETE") == DELETED * 3
    api.on("DELETE /workspaces/jane-1", GONE)
    with pytest.raises(NotFoundError):
        ws.delete()


def test_delete_gives_up(client: Client, api: FakeAPI) -> None:
    api.obeys = False
    api.on("GET /workspaces/jane-1", status("Starting"))
    with pytest.raises(WaitTimeoutError, match="not deleted"):
        client.workspaces.create("python", wait=False).delete(timeout=0.01)


def test_events_go_on_after_a_lost_connection(client: Client, api: FakeAPI) -> None:
    first = sse(("message", {"id": 1, "type": "event"}), ("message", {"id": 2, "type": "event"}))
    broken = Body(first, error=httpx.ReadError("lost"))
    api.on("GET /jobs/j1", broken, (503, {}), sse(("message", {"id": 3, "type": "event"})))
    api.on("GET /workspaces/jane-1", status("Starting"), (503, {}), status("Running"))
    seen: list[int] = []
    client.workspaces.create("python", on_event=lambda e: seen.append(e["id"]))
    assert seen == [1, 2, 3]
    assert broken.closed
    last_ids = [r.headers["Last-Event-ID"] for r in api.requests if "/jobs/" in str(r.url)]
    assert last_ids == ["0", "2", "2"]


def test_refused_while_waiting(client: Client, api: FakeAPI) -> None:
    api.on("GET /workspaces/jane-1", (403, {"msg": "no"}))
    with pytest.raises(APIError, match="no"):
        client.workspaces.create("python", timeout=5)


def test_list_stop_start(client: Client, api: FakeAPI) -> None:
    api.obeys = False
    api.on("GET /workspaces", [status("Running")])
    (ws,) = client.workspaces.list(all=True, blueprint="python")
    assert api.calls("GET") == ["/workspaces?all=true&blueprint=python"]
    assert ws.status == "Running"
    ws.stop()
    assert api.calls("DELETE") == ["/workspaces/jane-1"]
    ws.start()  # its job has ended already: 404
    assert api.calls("POST") == ["/workspaces/jane-1/start"]


def test_names_are_quoted(client: Client, api: FakeAPI) -> None:
    api.on("GET /workspaces/a%2F..%2Fb", {})
    with pytest.raises(APIError):
        client.workspaces.get("a/../b?x")
    assert api.calls("GET") == ["/workspaces/a%2F..%2Fb%3Fx"]
