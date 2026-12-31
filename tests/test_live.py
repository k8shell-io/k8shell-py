"""A run against a real installation; it creates a workspace of K8SHELL_BLUEPRINT."""

from __future__ import annotations

import os
from contextlib import suppress

import pytest

from k8shell import Client, NotFoundError

pytestmark = pytest.mark.live


def test_sandbox() -> None:
    with Client() as k8:
        with k8.workspaces.create(os.environ["K8SHELL_BLUEPRINT"]) as ws:
            assert ws.created, "the user has a workspace of this blueprint already"
            data = bytes(range(256)) * 100
            ws.files.write("sdk.bin", data)
            assert ws.files.read("sdk.bin") == data
            assert ws.exec("cat sdk.bin", text=False).stdout == data
            assert ws.exec("cat; exit 3", stdin="ž").exit_code == 3
            assert ws.exec("sleep 20", timeout=1).timed_out
            with ws.exec_stream("echo a; sleep 20") as output:
                assert next(iter(output)).data == "a\n"
            with pytest.raises(NotFoundError):
                ws.files.read("no-such-file")
        with suppress(NotFoundError):
            assert ws.refresh()["status"] == "Terminating"
