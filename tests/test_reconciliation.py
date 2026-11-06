"""Synthetic wire checks; PostgreSQL races are verified separately."""

from contextlib import contextmanager
from typing import Any

import pytest
from sqlalchemy.exc import SQLAlchemyError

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
    assert client.post("/api/idempotency/fence", headers=admin, json=body).status_code == 422
    assert (
        client.post(
            "/api/idempotency/fence",
            headers=admin,
            json={**body, "path": "/api/workflows", "extra": "x"},
        ).status_code
        == 422
    )
