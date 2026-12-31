from __future__ import annotations

import httpx
import pytest

from fake import FakeAPI
from k8shell import (
    APIError,
    AsyncClient,
    AuthenticationError,
    Client,
    ConflictError,
    K8shellError,
    NotFoundError,
    PermissionDeniedError,
)


def test_settings(monkeypatch: pytest.MonkeyPatch, api: FakeAPI) -> None:
    monkeypatch.delenv("K8SHELL_URL", raising=False)
    monkeypatch.delenv("K8SHELL_TOKEN", raising=False)
    with pytest.raises(K8shellError, match="K8SHELL_URL"):
        Client()
    monkeypatch.setenv("K8SHELL_URL", "https://env.test/api/v1/")
    with pytest.raises(K8shellError, match="K8SHELL_TOKEN"):
        Client()
    monkeypatch.setenv("K8SHELL_TOKEN", "k8sh_env\n")
    api.on("GET /x", {"ok": True})
    Client(http_client=httpx.Client(transport=httpx.MockTransport(api))).request("GET", "/x")
    assert str(api.requests[0].url) == "https://env.test/api/v1/x"
    assert api.requests[0].headers["Authorization"] == "Bearer k8sh_env"
    with pytest.raises(K8shellError, match="https://"):
        Client("env.test")


def test_request(client: Client, api: FakeAPI) -> None:
    api.on("POST /things", {"id": 1})
    assert client.request("POST", "/things", json={"a": 1}, params={"q": "x y"}) == {"id": 1}
    request = api.requests[-1]
    assert str(request.url) == "https://k8s.test/api/v1/things?q=x+y"
    assert request.headers["Authorization"] == "Bearer k8sh_t"
    assert request.headers["User-Agent"].startswith("k8shell-py/")


@pytest.mark.parametrize(
    ("status", "error"),
    [
        (400, APIError),
        (401, AuthenticationError),
        (403, PermissionDeniedError),
        (404, NotFoundError),
        (409, ConflictError),
        (500, APIError),
    ],
)
def test_errors(client: Client, api: FakeAPI, status: int, error: type[APIError]) -> None:
    api.on("GET /x", (status, {"status": status, "msg": "no", "code": "limit_reached"}))
    with pytest.raises(APIError) as caught:
        client.request("GET", "/x")
    assert type(caught.value) is error
    assert (caught.value.status, caught.value.message) == (status, "no")
    assert caught.value.code == "limit_reached"


def test_error_that_is_not_json() -> None:
    http = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(502, text="<html>")))
    with pytest.raises(APIError, match="Bad Gateway"):
        Client("https://k8s.test", "t", http_client=http).request("GET", "/x")


async def test_username_is_read_once(aclient: AsyncClient, api: FakeAPI) -> None:
    assert await aclient.username() == "jane"
    assert await aclient.username() == "jane"
    assert len(api.requests) == 1
