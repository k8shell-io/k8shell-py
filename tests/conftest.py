from __future__ import annotations

from collections.abc import AsyncIterator, Iterator

import httpx
import pytest

from fake import FakeAPI
from k8shell import AsyncClient, Client


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("k8shell._async._workspace.POLL_INTERVAL", 0.001)
    monkeypatch.setattr("k8shell._sync._workspace.POLL_INTERVAL", 0.001)
    monkeypatch.setattr("k8shell._sync._workspace.AGENT_RETRY_INTERVAL", 0.001)


@pytest.fixture
def api() -> FakeAPI:
    return FakeAPI()


@pytest.fixture
async def aclient(api: FakeAPI) -> AsyncIterator[AsyncClient]:
    http = httpx.AsyncClient(transport=httpx.MockTransport(api))
    async with AsyncClient("https://k8s.test/", "k8sh_t", http_client=http) as client:
        yield client


@pytest.fixture
def client(api: FakeAPI) -> Iterator[Client]:
    http = httpx.Client(transport=httpx.MockTransport(api))
    with Client("https://k8s.test/", "k8sh_t", http_client=http) as client:
        yield client
