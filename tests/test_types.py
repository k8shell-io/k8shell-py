from __future__ import annotations

import json
from pathlib import Path

from k8shell import types

SPEC = Path(__file__).parent.parent / "spec" / "openapi.json"


def test_every_schema_has_its_type() -> None:
    schemas = json.loads(SPEC.read_text())["components"]["schemas"]
    for name, schema in schemas.items():
        kind = getattr(types, name)
        if schema.get("properties"):
            assert set(kind.__annotations__) == set(schema["properties"]), name


def test_the_spec_has_what_the_sdk_uses() -> None:
    spec = json.loads(SPEC.read_text())
    operations = {
        o["operationId"] for p in spec["paths"].values() for o in p.values() if "operationId" in o
    }
    used = {"createWorkspace", "listWorkspaces", "getWorkspace", "shutdownWorkspace"}
    used |= {"startWorkspace", "streamProvisionJob", "execInWorkspace", "getMyProfile"}
    used |= {"downloadWorkspaceFile", "uploadWorkspaceFile"}
    assert used <= operations
    schemas = spec["components"]["schemas"]
    sent = {"command", "env", "workingDir", "stdin", "timeoutSeconds", "encoding"}
    assert set(schemas["ExecRequest"]["properties"]) == sent
