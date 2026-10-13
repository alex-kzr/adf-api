"""Synthetic source process witnesses through the actual offline HTTP ledger."""

from typing import Any
from uuid import uuid4

import pytest
from test_source_capsules import source_run


def allocation(seeded: dict[str, Any]) -> tuple[str, dict[str, Any], dict[str, Any]]:
    run = source_run(seeded)
    client = seeded["client"]
    response = client.post(
        "/internal/workers/register",
        headers=seeded["worker"],
        json={
            "worker_id": "source-process-worker",
            "capabilities": {
                "mock": {"ready": True},
                "review_protocols": ["source-capsule-v1"],
            },
            "allowed_roots": ["/home/adf/ai-factory"],
        },
    )
    assert response.status_code == 200, response.text
    execution_id = str(uuid4())
    response = client.post(
        "/internal/runs/" + run["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": execution_id,
            "node_id": "__process",
            "attempt": 1,
            "operation": "repo_inspect",
        },
    )
    assert response.status_code == 201, response.text
    response = client.post(
        "/internal/executions/" + execution_id + "/claim",
        headers=seeded["worker"],
        json={"worker_id": "source-process-worker"},
    )
    assert response.status_code == 200, response.text
    lease = {"worker_id": "source-process-worker", "epoch": response.json()["epoch"]}
    identity = {
        "journal_id": execution_id,
        "pid": 12345,
        "start_ticks": 42,
        "pgid": 12345,
        "session_id": 12345,
    }
    return execution_id, lease, identity


@pytest.mark.parametrize("key", ["pid", "start_ticks", "pgid", "session_id"])
@pytest.mark.parametrize("value", [0, -1, True, "12345", None, 2**63])
def test_source_heartbeat_requires_positive_numeric_process_identity(
    seeded: dict[str, Any], key: str, value: Any
) -> None:
    execution_id, lease, identity = allocation(seeded)
    response = seeded["client"].post(
        "/internal/executions/" + execution_id + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": {**identity, key: value}},
    )
    assert response.status_code == 403, response.text
    assert response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"


@pytest.mark.parametrize(
    "key", ["journal_id", "pid", "start_ticks", "pgid", "session_id"]
)
def test_source_heartbeat_refuses_partial_process_identity(
    seeded: dict[str, Any], key: str
) -> None:
    execution_id, lease, identity = allocation(seeded)
    identity.pop(key)
    response = seeded["client"].post(
        "/internal/executions/" + execution_id + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": identity},
    )
    assert response.status_code == 403, response.text
    assert response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"


def test_source_resume_requires_original_stopped_process_witness(
    seeded: dict[str, Any],
) -> None:
    from adf_api.models import Execution

    execution_id, lease, identity = allocation(seeded)
    client = seeded["client"]
    internal = "/internal/executions/" + execution_id
    public = "/api/runs/" + seeded["run"]["id"]
    heartbeat = {**lease, "process_identity": identity}
    response = client.post(
        internal + "/heartbeat", headers=seeded["worker"], json=heartbeat
    )
    assert response.status_code == 200, response.text
    response = client.post(
        public + "/pause",
        headers={**seeded["admin"], "Idempotency-Key": "source-pause"},
    )
    assert response.status_code == 202, response.text
    response = client.post(
        internal + "/heartbeat", headers=seeded["worker"], json=heartbeat
    )
    assert response.status_code == 200 and response.json()["pause_requested"] is True
    response = client.post(
        public + "/resume",
        headers={**seeded["admin"], "Idempotency-Key": "source-resume"},
    )
    assert response.status_code == 202, response.text
    response = client.post(
        internal + "/heartbeat", headers=seeded["worker"], json=heartbeat
    )
    assert response.status_code == 200 and response.json()["pause_requested"] is False
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.lease_expires_at = "2000-01-01T00:00:00+00:00"
    response = client.post(
        internal + "/heartbeat", headers=seeded["worker"], json=heartbeat
    )
    assert (
        response.status_code == 409 and response.json()["code"] == "EXECUTION_UNCERTAIN"
    )
    response = client.post(
        public + "/resume",
        headers={**seeded["admin"], "Idempotency-Key": "source-resume-uncertain"},
    )
    assert response.status_code == 202, response.text
    response = client.post(
        internal + "/heartbeat", headers=seeded["worker"], json=heartbeat
    )
    assert (
        response.status_code == 409 and response.json()["code"] == "EXECUTION_UNCERTAIN"
    )
    proof = {**identity, "child_group_stopped": True, "worktree_lock_reacquired": True}
    body = {**lease, "process_stopped": True, "evidence": proof}
    response = client.post(internal + "/reconcile", headers=seeded["worker"], json=body)
    assert response.status_code == 200, response.text
    assert response.json()["terminal"] is True and response.json()["status"] == "failed"
    replay = client.post(internal + "/reconcile", headers=seeded["worker"], json=body)
    assert replay.status_code == 200 and replay.json() == response.json()
    response = client.get(public, headers=seeded["admin"])
    assert response.status_code == 200, response.text
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None and row.process_identity == identity
        assert row.result == {
            "reason": "SUPERVISOR_RECONCILED",
            "process_stopped": True,
        }


@pytest.mark.parametrize(
    "key", ["pid", "start_ticks", "pgid", "session_id", "journal_id"]
)
def test_source_reconcile_requires_each_recorded_identity_field(
    seeded: dict[str, Any], key: str
) -> None:
    execution_id, lease, identity = allocation(seeded)
    client = seeded["client"]
    internal = "/internal/executions/" + execution_id
    response = client.post(
        internal + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": identity},
    )
    assert response.status_code == 200, response.text
    changed = {
        **identity,
        key: str(uuid4()) if key == "journal_id" else identity[key] + 1,
    }
    response = client.post(
        internal + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": changed},
    )
    assert (
        response.status_code == 409
        and response.json()["code"] == "PROCESS_IDENTITY_CHANGED"
    )
    response = client.post(
        internal + "/reconcile",
        headers=seeded["worker"],
        json={
            **lease,
            "process_stopped": True,
            "evidence": {
                **changed,
                "child_group_stopped": True,
                "worktree_lock_reacquired": True,
            },
        },
    )
    assert (
        response.status_code == 409
        and response.json()["code"] == "PROCESS_IDENTITY_CHANGED"
    )
    response = client.post(
        internal + "/reconcile",
        headers=seeded["worker"],
        json={
            **lease,
            "process_stopped": True,
            "evidence": {
                **identity,
                "child_group_stopped": True,
                "worktree_lock_reacquired": True,
            },
        },
    )
    assert response.status_code == 200 and response.json()["terminal"] is True


@pytest.mark.parametrize(
    "key", ["child_process", "terminal_evidence", "stdout", "source", "path"]
)
def test_source_process_routes_refuse_private_legacy_fields(
    seeded: dict[str, Any], key: str
) -> None:
    from adf_api.models import Execution

    execution_id, lease, identity = allocation(seeded)
    client = seeded["client"]
    internal = "/internal/executions/" + execution_id
    response = client.post(
        internal + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": identity},
    )
    assert response.status_code == 200, response.text
    canary = "SOURCE_PROCESS_PRIVATE_CANARY"
    for suffix, body in [
        ("/heartbeat", {**lease, "process_identity": {**identity, key: canary}}),
        (
            "/reconcile",
            {
                **lease,
                "process_stopped": True,
                "evidence": {
                    **identity,
                    key: canary,
                    "child_group_stopped": True,
                    "worktree_lock_reacquired": True,
                },
            },
        ),
    ]:
        response = client.post(internal + suffix, headers=seeded["worker"], json=body)
        assert (
            response.status_code == 403
            and response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"
        )
        assert canary not in response.text
    response = client.get("/api/runs/" + seeded["run"]["id"], headers=seeded["admin"])
    assert canary not in response.text
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert (
            row is not None
            and row.process_identity == identity
            and row.status == "running"
        )


@pytest.mark.parametrize(
    "value",
    [
        "SOURCE_PROCESS_NAME_CANARY.json",
        "00000000-0000-4000-8000-000000000001.json",
        "ABCDEF00-0000-4000-8000-000000000001",
        12345,
        None,
    ],
)
def test_source_process_routes_require_canonical_journal_uuid(
    seeded: dict[str, Any], value: Any
) -> None:
    execution_id, lease, identity = allocation(seeded)
    response = seeded["client"].post(
        "/internal/executions/" + execution_id + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": {**identity, "journal_id": value}},
    )
    assert (
        response.status_code == 403
        and response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"
    )
    assert "SOURCE_PROCESS_NAME_CANARY" not in response.text


@pytest.mark.parametrize(
    "key", ["child_group_stopped", "worktree_lock_reacquired", "process_stopped"]
)
def test_source_reconcile_requires_all_stop_and_lock_evidence(
    seeded: dict[str, Any], key: str
) -> None:
    execution_id, lease, identity = allocation(seeded)
    client = seeded["client"]
    internal = "/internal/executions/" + execution_id
    response = client.post(
        internal + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": identity},
    )
    assert response.status_code == 200, response.text
    proof = {
        **identity,
        "child_group_stopped": key != "child_group_stopped",
        "worktree_lock_reacquired": key != "worktree_lock_reacquired",
    }
    response = client.post(
        internal + "/reconcile",
        headers=seeded["worker"],
        json={**lease, "process_stopped": key != "process_stopped", "evidence": proof},
    )
    assert (
        response.status_code == 409
        and response.json()["code"] == "PROCESS_PROOF_REQUIRED"
    )


def test_source_reconcile_refuses_unrecorded_process_witness(
    seeded: dict[str, Any],
) -> None:
    execution_id, lease, identity = allocation(seeded)
    internal = "/internal/executions/" + execution_id
    response = seeded["client"].post(
        internal + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": {}},
    )
    assert response.status_code == 200, response.text
    response = seeded["client"].post(
        internal + "/reconcile",
        headers=seeded["worker"],
        json={
            **lease,
            "process_stopped": True,
            "evidence": {
                **identity,
                "child_group_stopped": True,
                "worktree_lock_reacquired": True,
            },
        },
    )
    assert response.status_code == 409, response.text
    assert response.json()["code"] == "PROCESS_PROOF_REQUIRED"


def test_source_reconcile_preserves_existing_terminal_without_process_record(
    seeded: dict[str, Any],
) -> None:
    from adf_api.models import Execution

    execution_id, lease, identity = allocation(seeded)
    client = seeded["client"]
    internal = "/internal/executions/" + execution_id
    terminal = {"error_code": "CANCEL_REQUESTED", "process_stopped": True}
    response = client.post(
        internal + "/result",
        headers=seeded["worker"],
        json={**lease, "status": "failed", "result": terminal},
    )
    assert response.status_code == 200, response.text
    response = client.post(
        internal + "/reconcile",
        headers=seeded["worker"],
        json={
            **lease,
            "process_stopped": True,
            "evidence": {
                **identity,
                "child_group_stopped": True,
                "worktree_lock_reacquired": True,
            },
        },
    )
    assert response.status_code == 200 and response.json()["terminal"] is True
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert (
            row is not None
            and row.process_identity == {}
            and row.result == terminal
            and row.status == "failed"
        )


def test_source_reconcile_refuses_stale_epoch_with_recorded_identity(
    seeded: dict[str, Any],
) -> None:
    execution_id, lease, identity = allocation(seeded)
    client = seeded["client"]
    internal = "/internal/executions/" + execution_id
    response = client.post(
        internal + "/heartbeat",
        headers=seeded["worker"],
        json={**lease, "process_identity": identity},
    )
    assert response.status_code == 200, response.text
    response = client.post(
        internal + "/reconcile",
        headers=seeded["worker"],
        json={
            **lease,
            "epoch": lease["epoch"] + 1,
            "process_stopped": True,
            "evidence": {
                **identity,
                "child_group_stopped": True,
                "worktree_lock_reacquired": True,
            },
        },
    )
    assert response.status_code == 409 and response.json()["code"] == "LEASE_STALE"
