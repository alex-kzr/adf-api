from typing import Any


def test_replay_safe_creation_requires_key_and_shares_ledger(harness: dict[str, Any]) -> None:
    client, admin = harness["client"], harness["admin"]
    body = {"name": "one", "graph_json": {"schema_version": "1", "nodes": [], "edges": []}}
    path = "/api/replay-safe/workflows"
    assert client.post(path, headers=admin, json=body).status_code == 422
    headers = {**admin, "Idempotency-Key": "safe-create"}
    first = client.post(path, headers=headers, json=body)
    replay = client.post("/api/workflows", headers=headers, json=body)
    assert first.status_code == replay.status_code == 201
    assert first.json()["id"] == replay.json()["id"]
    assert len(client.get("/api/workflows", headers=admin).json()["items"]) == 1


def test_replay_safe_creation_contract_requires_keys(harness: dict[str, Any]) -> None:
    client, admin = harness["client"], harness["admin"]
    paths = client.get("/openapi.json", headers=admin).json()["paths"]
    for kind in ("projects", "tasks", "agents", "workflows", "skills", "tools", "mcp-servers", "policies"):
        headers = paths[f"/api/replay-safe/{kind}"]["post"]["parameters"]
        assert next(p for p in headers if p["name"] == "idempotency-key")["required"]


def test_create_workflow_replays_same_key_and_rejects_changed_body(
    harness: dict[str, Any],
) -> None:
    client, admin = harness["client"], harness["admin"]
    headers = {**admin, "Idempotency-Key": "workflow-intent"}
    graph = {"schema_version": "1", "nodes": [], "edges": []}
    first = client.post(
        "/api/workflows", headers=headers, json={"name": "one", "graph_json": graph}
    )
    assert first.status_code == 201
    replay = client.post(
        "/api/workflows", headers=headers, json={"name": "one", "graph_json": graph}
    )
    assert replay.status_code == 201 and replay.json()["id"] == first.json()["id"]
    conflict = client.post(
        "/api/workflows", headers=headers, json={"name": "other", "graph_json": graph}
    )
    assert (
        conflict.status_code == 409
        and conflict.json()["code"] == "IDEMPOTENCY_CONFLICT"
    )
    assert len(client.get("/api/workflows", headers=admin).json()["items"]) == 1


def test_create_task_replays_same_key(harness: dict[str, Any]) -> None:
    client, admin = harness["client"], harness["admin"]
    project = client.post(
        "/api/projects",
        headers=admin,
        json={
            "name": "test",
            "repo_path": "/home/adf/ai-factory/projects/test/repo",
            "allowed_root": "/home/adf/ai-factory",
            "trusted": True,
        },
    ).json()
    headers = {**admin, "Idempotency-Key": "task-intent"}
    body = {"project_id": project["id"], "title": "one"}
    first = client.post("/api/replay-safe/tasks", headers=headers, json=body)
    replay = client.post("/api/tasks", headers=headers, json=body)
    assert first.status_code == replay.status_code == 201
    assert first.json()["id"] == replay.json()["id"]
    assert len(client.get("/api/tasks", headers=admin).json()["items"]) == 1


def test_create_project_replay_and_conflict(harness: dict[str, Any]) -> None:
    client, admin = harness["client"], harness["admin"]
    headers = {**admin, "Idempotency-Key": "project-intent"}
    body = {
        "name": "test",
        "repo_path": "/home/adf/ai-factory/projects/test/repo",
        "allowed_root": "/home/adf/ai-factory",
        "trusted": True,
    }
    first = client.post("/api/replay-safe/projects", headers=headers, json=body)
    replay = client.post("/api/projects", headers=headers, json=body)
    assert first.status_code == replay.status_code == 201
    assert first.json()["id"] == replay.json()["id"]
    conflict = client.post(
        "/api/projects", headers=headers, json={**body, "name": "other"}
    )
    assert (
        conflict.status_code == 409
        and conflict.json()["code"] == "IDEMPOTENCY_CONFLICT"
    )
    assert len(client.get("/api/projects", headers=admin).json()["items"]) == 1


def test_definition_key_is_scoped_to_kind(harness: dict[str, Any]) -> None:
    client, admin = harness["client"], harness["admin"]
    headers = {**admin, "Idempotency-Key": "shared-intent"}
    workflow = client.post(
        "/api/workflows",
        headers=headers,
        json={
            "name": "workflow",
            "graph_json": {"schema_version": "1", "nodes": [], "edges": []},
        },
    )
    policy = client.post(
        "/api/policies", headers=headers, json={"name": "policy", "manifest": {}}
    )
    assert workflow.status_code == policy.status_code == 201
    assert workflow.json()["id"] != policy.json()["id"]


def test_creation_idempotency_header_is_declared_optional(
    harness: dict[str, Any],
) -> None:
    client, admin = harness["client"], harness["admin"]
    schema = client.get("/openapi.json", headers=admin).json()
    for path in (
        "/api/projects",
        "/api/tasks",
        "/api/agents",
        "/api/workflows",
        "/api/skills",
        "/api/tools",
        "/api/mcp-servers",
        "/api/policies",
    ):
        headers = schema["paths"][path]["post"]["parameters"]
        parameter = next(p for p in headers if p["name"] == "idempotency-key")
        assert parameter["in"] == "header" and parameter["required"] is False


def test_invalid_keys_are_rejected_and_validation_failure_does_not_burn_key(
    harness: dict[str, Any],
) -> None:
    client, admin = harness["client"], harness["admin"]
    body = {
        "name": "test",
        "repo_path": "/home/adf/ai-factory/projects/test/repo",
        "allowed_root": "/home/adf/ai-factory",
        "trusted": True,
    }
    for key in ("", "x" * 129):
        response = client.post(
            "/api/projects", headers={**admin, "Idempotency-Key": key}, json=body
        )
        assert response.status_code == 422
        assert response.json()["code"] == "IDEMPOTENCY_REQUIRED"
    headers = {**admin, "Idempotency-Key": "retry-after-invalid-path"}
    invalid = client.post(
        "/api/projects", headers=headers, json={**body, "repo_path": "/mnt/c/invalid"}
    )
    assert invalid.status_code == 422 and invalid.json()["code"] == "INVALID_PATH"
    valid = client.post("/api/projects", headers=headers, json=body)
    assert valid.status_code == 201
