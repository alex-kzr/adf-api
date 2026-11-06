"""Synthetic wire checks; PostgreSQL races are verified separately."""

from contextlib import contextmanager
from typing import Any

import pytest
from sqlalchemy.exc import SQLAlchemyError
from test_manual_resolution import conflict_setup

from adf_api.errors import DomainError
from adf_api.routes_reconciliation import ledger_scope


@pytest.mark.parametrize(
    ("method", "path", "expected"),
    [
        ("POST", "/api/workflows", "admin:/api/workflows"),
        ("POST", "/api/runs", "admin:/api/runs"),
        (
            "POST",
            "/api/tasks/00000000-0000-0000-0000-000000000001/decompose",
            "admin:/api/tasks/00000000-0000-0000-0000-000000000001/decompose",
        ),
        (
            "POST",
            "/api/runs/00000000-0000-0000-0000-000000000001/pause",
            "admin:/api/runs/00000000-0000-0000-0000-000000000001/pause",
        ),
        (
            "PATCH",
            "/api/runs/00000000-0000-0000-0000-000000000001/plan",
            "admin:/api/runs/00000000-0000-0000-0000-000000000001/plan",
        ),
        (
            "POST",
            "/api/approvals/00000000-0000-0000-0000-000000000001/decision",
            "admin:/api/approvals/00000000-0000-0000-0000-000000000001",
        ),
    ],
)
def test_known_scope_mapping(method: str, path: str, expected: str) -> None:
    assert ledger_scope(method, path) == expected


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/api/idempotency/fence"),
        ("POST", "/api/workflows/invalid/versions"),
        ("POST", "/api/runs/INVALID/pause"),
        ("POST", "/api/runs/AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA/pause"),
        ("POST", "/api/tasks/00000000-0000-0000-0000-000000000001/pause"),
        ("DELETE", "/api/workflows"),
        ("PATCH", "/api/workflows/00000000-0000-0000-0000-000000000001"),
        ("POST", "/api/runs/00000000-0000-0000-0000-000000000001/plan"),
        ("POST", "/api/workflows?query=1"),
    ],
)
def test_unknown_scope_refused(method: str, path: str) -> None:
    with pytest.raises(DomainError):
        ledger_scope(method, path)


def test_fence_before_creation_and_committed_creation(harness: dict[str, Any]) -> None:
    client, admin = harness["client"], harness["admin"]
    body = {
        "name": "one",
        "graph_json": {"schema_version": "1", "nodes": [], "edges": []},
    }
    target = "/api/replay-safe/workflows"
    fence = "/api/idempotency/fence"
    request = {"method": "POST", "path": "/api/workflows", "key": "synthetic-a"}
    assert client.post(fence, json=request).status_code == 401
    assert (
        client.post(fence, headers=harness["worker"], json=request).status_code == 401
    )
    assert client.post(fence, headers=harness["orch"], json=request).status_code == 401
    assert client.post(fence, headers=admin, json=request).json() == {
        "status": "fenced"
    }
    assert client.post(fence, headers=admin, json=request).json() == {
        "status": "fenced"
    }
    blocked = client.post(
        target, headers={**admin, "Idempotency-Key": "synthetic-a"}, json=body
    )
    assert blocked.status_code == 409
    assert not client.get("/api/workflows", headers=admin).json()["items"]
    created = client.post(
        target, headers={**admin, "Idempotency-Key": "synthetic-b"}, json=body
    )
    assert created.status_code == 201
    assert client.post(
        fence, headers=admin, json={**request, "key": "synthetic-b"}
    ).json() == {"status": "completed"}
    assert (
        client.post(
            target, headers={**admin, "Idempotency-Key": "synthetic-b"}, json=body
        ).json()["id"]
        == created.json()["id"]
    )


def test_failed_fence_commit_does_not_report_success(
    harness: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    database, client, admin = harness["db"], harness["client"], harness["admin"]
    original_transaction = database.transaction

    @contextmanager
    def failing_transaction():
        with original_transaction() as session:
            yield session
            raise SQLAlchemyError("synthetic commit failure")

    with monkeypatch.context() as patch:
        patch.setattr(database, "transaction", failing_transaction)
        response = client.post(
            "/api/idempotency/fence",
            headers=admin,
            json={"method": "POST", "path": "/api/workflows", "key": "failed-commit"},
        )
    assert response.status_code == 503
    body = {
        "name": "one",
        "graph_json": {"schema_version": "1", "nodes": [], "edges": []},
    }
    created = client.post(
        "/api/replay-safe/workflows",
        headers={**admin, "Idempotency-Key": "failed-commit"},
        json=body,
    )
    assert created.status_code == 201


def test_unsupported_and_extra_fields_are_rejected(harness: dict[str, Any]) -> None:
    client, admin = harness["client"], harness["admin"]
    body = {"method": "POST", "path": "/api/workflows/id/versions", "key": "x"}
    assert (
        client.post("/api/idempotency/fence", headers=admin, json=body).status_code
        == 422
    )
    assert (
        client.post(
            "/api/idempotency/fence",
            headers=admin,
            json={**body, "path": "/api/workflows", "extra": "x"},
        ).status_code
        == 422
    )


@pytest.mark.parametrize(
    "kind",
    [
        "projects",
        "tasks",
        "agents",
        "workflows",
        "skills",
        "tools",
        "mcp-servers",
        "policies",
    ],
)
def test_creation_scope_matches_both_orders(seeded: dict[str, Any], kind: str) -> None:
    client, admin = seeded["client"], seeded["admin"]
    bodies = {
        "projects": {
            "name": "extra",
            "repo_path": "/home/adf/ai-factory/projects/extra/repo",
            "allowed_root": "/home/adf/ai-factory",
            "trusted": True,
        },
        "tasks": {"project_id": seeded["project"]["id"], "title": "extra"},
        "agents": {
            "name": "extra",
            "role": "Developer",
            "provider": "mock",
            "permission_profile": "trusted-development",
        },
        "workflows": {
            "name": "extra",
            "graph_json": {"schema_version": "1", "nodes": [], "edges": []},
        },
        "skills": {
            "name": "extra",
            "manifest": {
                "path": "/home/adf/ai-factory/skills/test",
                "version": "1",
                "hash": "a" * 64,
            },
        },
        "tools": {
            "name": "extra",
            "manifest": {
                "input_schema": {},
                "permission": "read",
                "provider_mappings": {},
            },
        },
        "mcp-servers": {
            "name": "extra",
            "manifest": {
                "argv": ["python", "-m", "synthetic"],
                "trusted": True,
                "allowed_tools": [],
            },
        },
        "policies": {"name": "extra", "manifest": {}},
    }
    logical, actual = "/api/" + kind, "/api/replay-safe/" + kind

    def fence(key: str) -> dict[str, str]:
        response = client.post(
            "/api/idempotency/fence",
            headers=admin,
            json={"method": "POST", "path": logical, "key": key},
        )
        assert response.status_code == 200, response.text
        return response.json()

    before = {row["id"] for row in client.get(logical, headers=admin).json()["items"]}
    assert fence("blocked-" + kind) == {"status": "fenced"}
    blocked = client.post(
        actual,
        headers={**admin, "Idempotency-Key": "blocked-" + kind},
        json=bodies[kind],
    )
    assert (
        blocked.status_code == 409 and blocked.json()["code"] == "IDEMPOTENCY_CONFLICT"
    )
    assert {
        row["id"] for row in client.get(logical, headers=admin).json()["items"]
    } == before
    created = client.post(
        actual,
        headers={**admin, "Idempotency-Key": "created-" + kind},
        json=bodies[kind],
    )
    assert created.status_code == 201, created.text
    assert fence("created-" + kind) == {"status": "completed"}


@pytest.mark.parametrize(
    "case", ["pause", "resume", "cancel", "plan", "run", "decompose"]
)
def test_run_scope_matches_both_orders(seeded: dict[str, Any], case: str) -> None:
    client, admin = seeded["client"], seeded["admin"]
    run_id, task_id = seeded["run"]["id"], seeded["task"]["id"]
    if case in {"run", "decompose"}:
        task = client.post(
            "/api/tasks",
            headers=admin,
            json={
                "project_id": seeded["project"]["id"],
                "title": "independent",
                "status": "ready",
            },
        )
        assert task.status_code == 201
        task_id = task.json()["id"]
    method = "POST"
    if case == "run":
        path, body = "/api/runs", {**seeded["run_body"], "task_id": task_id}
    elif case == "decompose":
        path = f"/api/tasks/{task_id}/decompose"
        body = {
            "agent_config_version_id": seeded["agents"]["Planner"]["config_version_id"]
        }
    elif case == "plan":
        method, path = "PATCH", f"/api/runs/{run_id}/plan"
        body = {
            "revision": seeded["run"]["revision"],
            "tasks": [{"id": "a", "title": "one"}],
        }
    else:
        path, body = f"/api/runs/{run_id}/{case}", {}

    def fence(key: str) -> dict[str, str]:
        result = client.post(
            "/api/idempotency/fence",
            headers=admin,
            json={"method": method, "path": path, "key": key},
        )
        assert result.status_code == 200, result.text
        return result.json()

    before_run = client.get(f"/api/runs/{run_id}", headers=admin).json()
    before_runs = {
        row["id"] for row in client.get("/api/runs", headers=admin).json()["items"]
    }
    assert fence("blocked-" + case) == {"status": "fenced"}
    blocked = client.request(
        method, path, headers={**admin, "Idempotency-Key": "blocked-" + case}, json=body
    )
    assert (
        blocked.status_code == 409 and blocked.json()["code"] == "IDEMPOTENCY_CONFLICT"
    )
    assert (
        client.get(f"/api/runs/{run_id}", headers=admin).json()["revision"]
        == before_run["revision"]
    )
    assert {
        row["id"] for row in client.get("/api/runs", headers=admin).json()["items"]
    } == before_runs
    created = client.request(
        method, path, headers={**admin, "Idempotency-Key": "created-" + case}, json=body
    )
    assert created.status_code in {200, 201, 202}, created.text
    assert fence("created-" + case) == {"status": "completed"}


def test_resolution_and_approval_scope_match_both_orders(
    seeded: dict[str, Any],
) -> None:
    setup = conflict_setup(seeded, resume=False)
    client, admin = seeded["client"], seeded["admin"]
    resolution = f"/api/runs/{setup['run_id']}/resolution"
    approval = setup["approval"]
    decision = f"/api/approvals/{approval['id']}/decision"

    def fence(path: str, key: str) -> dict[str, str]:
        result = client.post(
            "/api/idempotency/fence",
            headers=admin,
            json={"method": "POST", "path": path, "key": key},
        )
        assert result.status_code == 200
        return result.json()

    assert fence(resolution, "resolution-tree") == {"status": "completed"}
    assert fence(resolution, "resolution-blocked") == {"status": "fenced"}
    blocked_resolution = client.post(
        resolution,
        headers={**admin, "Idempotency-Key": "resolution-blocked"},
        json={"execution_id": setup["original_id"], "tree_sha": "e" * 40},
    )
    assert blocked_resolution.status_code == 409
    assert blocked_resolution.json()["code"] == "IDEMPOTENCY_CONFLICT"

    body = {
        "decision": "approve",
        "snapshot_hash": approval["snapshot_hash"],
        "revision": approval["revision"],
    }
    assert fence(decision, "approval-blocked") == {"status": "fenced"}
    blocked_decision = client.post(
        decision, headers={**admin, "Idempotency-Key": "approval-blocked"}, json=body
    )
    assert blocked_decision.status_code == 409
    assert blocked_decision.json()["code"] == "IDEMPOTENCY_CONFLICT"
    accepted = client.post(
        decision, headers={**admin, "Idempotency-Key": "approval-accepted"}, json=body
    )
    assert accepted.status_code == 200
    assert fence(decision, "approval-accepted") == {"status": "completed"}
