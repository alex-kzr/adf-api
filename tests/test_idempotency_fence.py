"""Offline ledger primitives; these do not prove PostgreSQL concurrency."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from adf_api.errors import DomainError
from adf_api.ledger import fence_idempotency, idempotent


def test_fence_before_command_prevents_operation(harness: dict[str, Any]) -> None:
    database = harness["db"]
    scope = "admin:/api/workflows"
    called: list[bool] = []
    with database.transaction() as session:
        assert fence_idempotency(session, "key-a", scope) == "fenced"
    with database.transaction() as session:
        assert fence_idempotency(session, "key-a", scope) == "fenced"
    with pytest.raises(DomainError) as error, database.transaction() as session:
        idempotent(session, "key-a", scope, {}, lambda: called.append(True) or {})
    assert error.value.code == "IDEMPOTENCY_CONFLICT"
    assert called == []


def test_fence_after_commit_reports_completed_and_preserves_receipt(
    harness: dict[str, Any],
) -> None:
    database = harness["db"]
    scope = "admin:/api/workflows"
    with database.transaction() as session:
        assert idempotent(session, "key-b", scope, {}, lambda: {"id": "one"}) == {
            "id": "one"
        }
    with database.transaction() as session:
        assert fence_idempotency(session, "key-b", scope) == "completed"
        assert fence_idempotency(session, "key-b", "admin:/api/tasks") == "fenced"
    with database.transaction() as session:
        assert idempotent(session, "key-b", scope, {}, lambda: {"id": "two"}) == {
            "id": "one"
        }


def test_rolled_back_fence_does_not_claim_completion(harness: dict[str, Any]) -> None:
    database = harness["db"]
    scope = "admin:/api/workflows"
    with pytest.raises(RuntimeError), database.transaction() as session:
        assert fence_idempotency(session, "key-c", scope) == "fenced"
        raise RuntimeError("synthetic rollback")
    with database.transaction() as session:
        assert idempotent(session, "key-c", scope, {}, lambda: {"id": "one"}) == {
            "id": "one"
        }


def test_fence_after_failed_command_does_not_claim_completion(harness: dict[str, Any]) -> None:
    database = harness["db"]
    scope = "admin:/api/workflows"

    def fail() -> dict[str, Any]:
        raise RuntimeError("synthetic failure")

    with pytest.raises(RuntimeError), database.transaction() as session:
        idempotent(session, "key-d", scope, {}, fail)
    with database.transaction() as session:
        assert fence_idempotency(session, "key-d", scope) == "fenced"


@pytest.mark.parametrize("key", [None, "", "x" * 129])
def test_fence_rejects_invalid_key(harness: dict[str, Any], key: str | None) -> None:
    database = harness["db"]
    with pytest.raises(DomainError) as error, database.transaction() as session:
        fence_idempotency(session, key, "admin:/api/workflows")
    assert error.value.code == "IDEMPOTENCY_REQUIRED"


def test_command_and_fence_use_same_postgres_advisory_lock() -> None:
    fence_session = MagicMock()
    command_session = MagicMock()
    for session in (fence_session, command_session):
        session.get_bind.return_value.dialect.name = "postgresql"
        session.get.return_value = None
    assert fence_idempotency(fence_session, "key", "admin:/api/workflows") == "fenced"
    assert idempotent(command_session, "key", "admin:/api/workflows", {}, lambda: {}) == {}
    fence_sql, fence_parameters = fence_session.execute.call_args.args
    command_sql, command_parameters = command_session.execute.call_args.args
    assert str(fence_sql) == str(command_sql) == "SELECT pg_advisory_xact_lock(:lock)"
    assert fence_parameters == command_parameters
