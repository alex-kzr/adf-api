"""Offline source-consent boundaries; synthetic opaque IDs only."""

from typing import Any
from uuid import uuid4

import pytest

from adf_api.models import Run, Task


def source_run(seeded: dict[str, Any]) -> dict[str, Any]:
    with seeded["db"].transaction() as session:
        session.get(Run, seeded["run"]["id"]).status = "failed"
        session.get(Task, seeded["task"]["id"]).status = "ready"
    recipient = {
        "provider": "codex",
        "backend": "shared",
        "cli_version": "0.157.0",
        "profile_id": str(uuid4()),
        "account_ref": str(uuid4()),
        "account_category": "chatgpt",
    }
    response = seeded["client"].post(
        "/api/runs",
        headers={**seeded["admin"], "Idempotency-Key": "source-run"},
        json={
            **seeded["run_body"],
            "review_protocol": "source-capsule-v1",
            "review_context_selection": {"id": str(uuid4()), "sha256": "f" * 64},
            "review_recipient": recipient,
        },
    )
    assert response.status_code == 201, response.text
    seeded["run"] = response.json()
    return seeded["run"]


def test_opt_in_run_stamps_the_worker_request(seeded: dict[str, Any]) -> None:
    run = source_run(seeded)
    assert run["review_protocol"] == "source-capsule-v1"
    response = seeded["client"].post(
        "/internal/runs/" + run["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": str(uuid4()),
            "node_id": "__inspect",
            "attempt": 1,
            "operation": "repo_inspect",
        },
    )
    assert response.status_code == 201, response.text
    request = response.json()["request"]
    assert request["review_protocol"] == "source-capsule-v1"
    assert request["review_context_selection"] == run["review_context_selection"]
    assert request["review_recipient"] == run["review_recipient"]


def complete(
    seeded: dict[str, Any],
    operation: str,
    request: dict[str, Any],
    result: dict[str, Any],
    *,
    supported: bool = True,
) -> dict[str, Any]:
    client = seeded["client"]
    registration = client.post(
        "/internal/workers/register",
        headers=seeded["worker"],
        json={
            "worker_id": "capsule-worker",
            "capabilities": {
                "mock": {"ready": True},
                "review_protocols": ["source-capsule-v1"] if supported else [],
            },
            "allowed_roots": ["/home/adf/ai-factory"],
        },
    )
    assert registration.status_code == 200, registration.text
    execution_id = str(uuid4())
    response = client.post(
        "/internal/runs/" + seeded["run"]["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": execution_id,
            "node_id": "__" + operation,
            "attempt": 1,
            "operation": operation,
            "request": request,
        },
    )
    assert response.status_code == 201, response.text
    job = response.json()
    claim = client.post(
        "/internal/executions/" + execution_id + "/claim",
        headers=seeded["worker"],
        json={"worker_id": "capsule-worker"},
    )
    assert claim.status_code == 200, claim.text
    if operation == "prepare_review":
        from uuid import NAMESPACE_URL, uuid5

        from adf_api.privacy import digest

        run = seeded["run"]
        result = {
            "process_stopped": True,
            "capsule": {
                "protocol": "source-capsule-v1",
                "capsule_id": str(
                    uuid5(NAMESPACE_URL, execution_id + ":source-capsule-v1")
                ),
                "project_id": run["project_id"],
                "run_id": run["id"],
                "target_execution_id": request["target_execution_id"],
                "root_base_sha": "a" * 40,
                "base_tree_sha": "c" * 40,
                "tree_sha": "b" * 40,
                "capsule_sha256": "d" * 64,
                "requirements_sha256": "e" * 64,
                "recipient_sha256": digest(run["review_recipient"]),
                "file_count": 1,
                "version_count": 2,
                "serialized_bytes": 512,
                "reviewer_id": job["request"]["agent"]["id"],
                "reviewer_config_id": job["request"]["agent_config_version"],
                "developer_id": seeded["agents"]["Developer"]["id"],
                "recipient": run["review_recipient"],
                "delivery_capability": "unverified",
            },
        }
    terminal = client.post(
        "/internal/executions/" + execution_id + "/result",
        headers=seeded["worker"],
        json={
            "worker_id": "capsule-worker",
            "epoch": claim.json()["epoch"],
            "status": "succeeded",
            "result": result,
        },
    )
    assert terminal.status_code == 200, terminal.text
    return {
        **job,
        "lease": {"worker_id": "capsule-worker", "epoch": claim.json()["epoch"]},
        "result": result,
    }


def prepared(seeded: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    from conftest import approve

    source_run(seeded)
    approve(seeded)
    target = complete(
        seeded,
        "agent_task",
        {},
        {"tree_sha": "b" * 40, "base_tree_sha": "c" * 40, "process_stopped": True},
    )
    request = {"target_execution_id": target["id"], "tree_sha": "b" * 40}
    complete(
        seeded,
        "test",
        request,
        {
            "tree_sha": "b" * 40,
            "process_stopped": True,
            "test_results": [
                {
                    "check_id": "unit",
                    "status": "passed",
                    "exit_code": 0,
                    "tree_sha": "b" * 40,
                }
            ],
        },
    )
    preparation = complete(seeded, "prepare_review", request, {})
    response = seeded["client"].get(
        "/api/runs/" + seeded["run"]["id"] + "/review-capsules", headers=seeded["admin"]
    )
    assert response.status_code == 200, response.text
    assert len(response.json()["items"]) == 1
    return preparation, response.json()["items"][0]


def grant_body(capsule: dict[str, Any]) -> dict[str, Any]:
    from datetime import UTC, datetime, timedelta

    return {
        "revision": capsule["revision"],
        "capsule_sha256": capsule["metadata"]["capsule_sha256"],
        "inspected_sha256": capsule["metadata"]["capsule_sha256"],
        "expires_at": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
        "purpose": "independent-code-review",
        "max_attempts": 1,
        "retention": {
            "local_seconds": 600,
            "provider_policy": "owner-accepted-subscription-retention",
        },
    }


def test_exact_inspected_human_grant_is_durable_and_revocable(
    seeded: dict[str, Any],
) -> None:
    _preparation, capsule = prepared(seeded)
    route = "/api/review-capsules/" + capsule["id"]
    body = grant_body(capsule)
    client = seeded["client"]
    denied = client.post(route + "/grant", headers=seeded["worker"], json=body)
    assert denied.status_code == 401
    granted = client.post(route + "/grant", headers=seeded["admin"], json=body)
    assert granted.status_code == 200, granted.text
    assert granted.json()["grant"]["state"] == "active"
    repeated = client.post(route + "/grant", headers=seeded["admin"], json=body)
    assert repeated.json() == granted.json()
    revoked = client.post(
        route + "/revoke",
        headers=seeded["admin"],
        json={"revision": granted.json()["grant"]["revision"]},
    )
    assert revoked.status_code == 200, revoked.text
    assert revoked.json()["grant"]["state"] == "revoked"
    assert (
        client.post(route + "/grant", headers=seeded["admin"], json=body).json()["code"]
        == "GRANT_REVOKED"
    )


def test_source_mode_rejects_forged_delivery_capability(seeded: dict[str, Any]) -> None:
    run = source_run(seeded)
    for operation in ["review", "git_commit", "integrate"]:
        response = seeded["client"].post(
            "/internal/runs/" + run["id"] + "/executions",
            headers=seeded["orch"],
            json={
                "execution_id": str(uuid4()),
                "node_id": "__" + operation,
                "attempt": 1,
                "operation": operation,
                "request": {
                    "delivery_capability": "verified",
                    "native_capability": True,
                },
            },
        )
        assert response.json()["code"] == "REVIEW_CAPABILITY_UNVERIFIED", response.text


def test_source_result_and_replay_cannot_publish_source(seeded: dict[str, Any]) -> None:
    preparation, capsule = prepared(seeded)
    client = seeded["client"]
    route = "/internal/executions/" + preparation["id"]
    attack = {
        **preparation["result"],
        "stdout": "CANARY_PRIVATE_BODY",
        "path": "private-name.py",
    }
    response = client.post(
        route + "/result",
        headers=seeded["worker"],
        json={**preparation["lease"], "status": "succeeded", "result": attack},
    )
    assert response.status_code == 403, response.text
    assert response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"
    event = {
        "event_id": str(uuid4()),
        "sequence": 1,
        "type": "output",
        "payload": {"text": "CANARY_PRIVATE_BODY"},
    }
    response = client.post(
        route + "/events",
        headers=seeded["worker"],
        json={**preparation["lease"], "events": [event]},
    )
    assert response.status_code == 403, response.text
    import base64

    response = client.post(
        route + "/artifacts",
        headers=seeded["worker"],
        json={
            **preparation["lease"],
            "kind": "change_diff",
            "content_base64": base64.b64encode(b"CANARY_PRIVATE_BODY").decode(),
        },
    )
    assert response.status_code == 403, response.text
    response = client.post(
        route + "/reconcile",
        headers=seeded["worker"],
        json={
            **preparation["lease"],
            "process_stopped": True,
            "evidence": {
                "journal_id": preparation["id"],
                "worktree_lock_reacquired": True,
                "stdout": "CANARY_PRIVATE_BODY",
            },
        },
    )
    assert response.status_code == 403, response.text
    response = client.get("/api/runs/" + seeded["run"]["id"], headers=seeded["admin"])
    assert "CANARY_PRIVATE_BODY" not in response.text
    assert "src/a.py" not in response.text
    assert capsule["metadata"]["delivery_capability"] == "unverified"


def test_legacy_worker_cannot_claim_source_job(seeded: dict[str, Any]) -> None:
    run = source_run(seeded)
    client = seeded["client"]
    client.post(
        "/internal/workers/register",
        headers=seeded["worker"],
        json={
            "worker_id": "old-worker",
            "capabilities": {"mock": {"ready": True}, "native_capability": True},
            "allowed_roots": ["/home/adf/ai-factory"],
        },
    )
    response = client.post(
        "/internal/runs/" + run["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": str(uuid4()),
            "node_id": "__inspect",
            "attempt": 1,
            "operation": "repo_inspect",
        },
    )
    assert response.status_code == 201, response.text
    response = client.post(
        "/internal/executions/" + response.json()["id"] + "/claim",
        headers=seeded["worker"],
        json={"worker_id": "old-worker"},
    )
    assert response.json()["code"] == "REVIEW_PROTOCOL_UNSUPPORTED", response.text


def test_source_orchestrator_node_cannot_echo_raw_output(
    seeded: dict[str, Any],
) -> None:
    run = source_run(seeded)
    response = seeded["client"].post(
        "/internal/runs/" + run["id"] + "/nodes",
        headers=seeded["orch"],
        json={
            "node_id": "dev",
            "status": "failed",
            "result": {
                "error_code": "REVIEW_CAPABILITY_UNVERIFIED",
                "message": "CANARY_PRIVATE_BODY",
            },
        },
    )
    assert response.status_code == 403, response.text
    assert response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"


def test_existing_event_replay_is_filtered_for_source_runs(
    seeded: dict[str, Any],
) -> None:
    from adf_api.models import Event

    run = source_run(seeded)
    with seeded["db"].transaction() as session:
        row = session.get(Run, run["id"])
        row.event_sequence += 1
        session.add(
            Event(
                id=str(uuid4()),
                run_id=row.id,
                run_sequence=row.event_sequence,
                type="output",
                payload={"text": "CANARY_PRIVATE_BODY"},
            )
        )
        row.status = "failed"
    response = seeded["client"].get(
        "/api/runs/" + run["id"] + "/event-history", headers=seeded["admin"]
    )
    assert response.status_code == 200, response.text
    assert "CANARY_PRIVATE_BODY" not in response.text
    response = seeded["client"].get(
        "/api/runs/" + run["id"] + "/events", headers=seeded["admin"]
    )
    assert "CANARY_PRIVATE_BODY" not in response.text
    assert "privacy.blocked" in response.text


def test_grant_rejects_inspection_staleness_and_mutation(
    seeded: dict[str, Any],
) -> None:
    _preparation, capsule = prepared(seeded)
    body = grant_body(capsule)
    route = "/api/review-capsules/" + capsule["id"] + "/grant"
    for update, code in [
        ({"inspected_sha256": "f" * 64}, "CAPSULE_DIGEST_MISMATCH"),
        ({"revision": 2}, "VERSION_CONFLICT"),
        ({"max_attempts": True}, "VALIDATION_ERROR"),
        (
            {
                "retention": {
                    "local_seconds": 0,
                    "provider_policy": "owner-accepted-subscription-retention",
                }
            },
            "VALIDATION_ERROR",
        ),
    ]:
        response = seeded["client"].post(
            route, headers=seeded["admin"], json={**body, **update}
        )
        assert response.json()["code"] == code, response.text
    granted = seeded["client"].post(route, headers=seeded["admin"], json=body)
    assert granted.status_code == 200, granted.text
    response = seeded["client"].post(
        route,
        headers=seeded["admin"],
        json={**body, "retention": {**body["retention"], "local_seconds": 601}},
    )
    assert response.json()["code"] == "IDEMPOTENCY_CONFLICT"


def test_expired_grant_is_never_reactivated(seeded: dict[str, Any]) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import select

    from adf_api.models import SourceDisclosureGrant

    _preparation, capsule = prepared(seeded)
    body = grant_body(capsule)
    route = "/api/review-capsules/" + capsule["id"] + "/grant"
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).status_code
        == 200
    )
    with seeded["db"].transaction() as session:
        grant = session.scalar(
            select(SourceDisclosureGrant).where(
                SourceDisclosureGrant.capsule_id == capsule["id"]
            )
        )
        grant.expires_at = (datetime.now(UTC) - timedelta(seconds=2)).isoformat()
    listing = seeded["client"].get(
        "/api/runs/" + seeded["run"]["id"] + "/review-capsules", headers=seeded["admin"]
    )
    assert listing.json()["items"][0]["grant"]["state"] == "expired"
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).json()["code"]
        == "GRANT_EXPIRED"
    )


def test_cancel_invalidates_source_consent(seeded: dict[str, Any]) -> None:
    _preparation, capsule = prepared(seeded)
    body = grant_body(capsule)
    route = "/api/review-capsules/" + capsule["id"] + "/grant"
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).status_code
        == 200
    )
    cancelled = seeded["client"].post(
        "/api/runs/" + seeded["run"]["id"] + "/cancel",
        headers={**seeded["admin"], "Idempotency-Key": "cancel-source"},
    )
    assert cancelled.status_code == 202, cancelled.text
    listing = seeded["client"].get(
        "/internal/runs/" + seeded["run"]["id"] + "/review-capsules",
        headers=seeded["orch"],
    )
    assert listing.json()["items"][0]["grant"]["state"] == "invalidated"
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).json()["code"]
        == "SNAPSHOT_STALE"
    )


def test_capsule_tamper_cannot_return_private_metadata(seeded: dict[str, Any]) -> None:
    from adf_api.models import ReviewCapsule

    _preparation, capsule = prepared(seeded)
    with seeded["db"].transaction() as session:
        row = session.get(ReviewCapsule, capsule["id"])
        row.data = {**row.data, "preview_path": "CANARY_PRIVATE_BODY"}
    response = seeded["client"].get(
        "/api/runs/" + seeded["run"]["id"] + "/review-capsules", headers=seeded["admin"]
    )
    assert response.status_code == 403, response.text
    assert "CANARY_PRIVATE_BODY" not in response.text


def test_dispatch_refuses_source_selection_override(seeded: dict[str, Any]) -> None:
    run = source_run(seeded)
    for field, value in [
        ("review_protocol", "legacy-v1"),
        ("review_context_selection", None),
        ("review_recipient", run["review_recipient"]),
        ("acceptance_criteria", ["CANARY_PRIVATE_BODY"]),
    ]:
        response = seeded["client"].post(
            "/internal/runs/" + run["id"] + "/executions",
            headers=seeded["orch"],
            json={
                "execution_id": str(uuid4()),
                "node_id": "__inspect",
                "attempt": 1,
                "operation": "repo_inspect",
                "request": {field: value},
            },
        )
        assert response.status_code == 422, response.text
        assert response.json()["code"] == "INVALID_REQUEST"


def test_unverified_native_writer_route_is_blocked(seeded: dict[str, Any]) -> None:
    run = source_run(seeded)
    with seeded["db"].transaction() as session:
        row = session.get(Run, run["id"])
        snapshot = {**row.snapshot}
        by_role = {
            role: {**agent, "provider": "codex"}
            for role, agent in snapshot["agents_by_role"].items()
        }
        row.snapshot = {**snapshot, "agents_by_role": by_role}
    for operation in ["agent_task", "planner"]:
        response = seeded["client"].post(
            "/internal/runs/" + run["id"] + "/executions",
            headers=seeded["orch"],
            json={
                "execution_id": str(uuid4()),
                "node_id": "__" + operation,
                "attempt": 1,
                "operation": operation,
            },
        )
        assert response.json()["code"] == "REVIEW_CAPABILITY_UNVERIFIED", response.text


@pytest.mark.parametrize(
    "field,value",
    [
        ("root_base_sha", "f" * 40),
        ("tree_sha", "f" * 40),
        ("base_tree_sha", "f" * 40),
        ("reviewer_id", str(uuid4())),
        ("reviewer_config_id", str(uuid4())),
        ("developer_id", str(uuid4())),
        ("recipient_sha256", "f" * 64),
        ("target_execution_id", str(uuid4())),
    ],
)
def test_preparation_result_cannot_register_wrong_bound_metadata(
    seeded: dict[str, Any], field: str, value: Any
) -> None:
    from uuid import NAMESPACE_URL, uuid5

    preparation, capsule = prepared(seeded)
    client = seeded["client"]
    execution_id = str(uuid4())
    dispatched = client.post(
        "/internal/runs/" + seeded["run"]["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": execution_id,
            "node_id": "__new-prepare",
            "attempt": 1,
            "operation": "prepare_review",
            "request": {
                "target_execution_id": capsule["metadata"]["target_execution_id"],
                "tree_sha": "b" * 40,
            },
        },
    )
    assert dispatched.status_code == 201, dispatched.text
    claimed = client.post(
        "/internal/executions/" + execution_id + "/claim",
        headers=seeded["worker"],
        json={"worker_id": "capsule-worker"},
    )
    assert claimed.status_code == 200, claimed.text
    payload = {
        "process_stopped": True,
        "capsule": {
            **preparation["result"]["capsule"],
            "capsule_id": str(
                uuid5(NAMESPACE_URL, execution_id + ":source-capsule-v1")
            ),
            field: value,
        },
    }
    response = client.post(
        "/internal/executions/" + execution_id + "/result",
        headers=seeded["worker"],
        json={
            "worker_id": "capsule-worker",
            "epoch": claimed.json()["epoch"],
            "status": "succeeded",
            "result": payload,
        },
    )
    assert response.json()["code"] == "SOURCE_CAPSULE_CHANGED", response.text
    listing = client.get(
        "/api/runs/" + seeded["run"]["id"] + "/review-capsules", headers=seeded["admin"]
    )
    assert len(listing.json()["items"]) == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("file_count", 17),
        ("version_count", 33),
        ("serialized_bytes", 65537),
        ("file_count", True),
        ("delivery_capability", "verified"),
        ("reviewer_id", "private-name.py"),
        ("preview_path", "CANARY_PRIVATE_BODY"),
    ],
)
def test_result_metadata_uses_closed_structural_bounds(
    seeded: dict[str, Any], field: str, value: Any
) -> None:
    preparation, _capsule = prepared(seeded)
    payload = {
        "process_stopped": True,
        "capsule": {**preparation["result"]["capsule"], field: value},
    }
    response = seeded["client"].post(
        "/internal/executions/" + preparation["id"] + "/result",
        headers=seeded["worker"],
        json={**preparation["lease"], "status": "succeeded", "result": payload},
    )
    assert response.status_code == 403, response.text
    assert response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"
    assert "CANARY_PRIVATE_BODY" not in response.text
    assert "private-name.py" not in response.text


def test_source_run_validation_never_echoes_private_values(
    seeded: dict[str, Any],
) -> None:
    client = seeded["client"]
    response = client.post(
        "/api/runs",
        headers={**seeded["admin"], "Idempotency-Key": "invalid-source"},
        json={
            **seeded["run_body"],
            "review_context_paths": ["CANARY_PRIVATE_FILENAME"],
            "CANARY_PRIVATE_EXTRA_KEY": "CANARY_PRIVATE_BODY",
        },
    )
    assert response.status_code == 422
    assert "CANARY_PRIVATE" not in response.text


@pytest.mark.parametrize("change", ["selection", "criteria", "checks", "tree"])
def test_changed_scope_or_evidence_invalidates_grant(
    seeded: dict[str, Any], change: str
) -> None:
    from adf_api.models import Execution

    _preparation, capsule = prepared(seeded)
    body = grant_body(capsule)
    route = "/api/review-capsules/" + capsule["id"] + "/grant"
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).status_code
        == 200
    )
    with seeded["db"].transaction() as session:
        run = session.get(Run, seeded["run"]["id"])
        if change == "tree":
            target = session.get(Execution, capsule["metadata"]["target_execution_id"])
            target.result = {**target.result, "tree_sha": "f" * 40}
        elif change == "checks":
            project = {
                **run.snapshot["project"],
                "checks": [{"id": "changed", "argv": ["python", "-m", "unittest"]}],
            }
            run.snapshot = {**run.snapshot, "project": project}
        elif change == "selection":
            run.snapshot = {
                **run.snapshot,
                "review_context_selection": {"id": str(uuid4()), "sha256": "f" * 64},
            }
        else:
            tasks = {
                key: {**value, "acceptance_criteria": ["Changed criterion"]}
                for key, value in run.snapshot["task_snapshots"].items()
            }
            run.snapshot = {**run.snapshot, "task_snapshots": tasks}
    response = seeded["client"].get(
        "/api/runs/" + seeded["run"]["id"] + "/review-capsules", headers=seeded["admin"]
    )
    assert response.json()["items"][0]["grant"]["state"] == "invalidated", response.text
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).json()["code"]
        == "SNAPSHOT_STALE"
    )


@pytest.mark.parametrize(
    "payload",
    [
        {"status": ["CANARY_PRIVATE_BODY"]},
        {"error_code": {"text": "CANARY_PRIVATE_BODY"}},
        {"capsule_id": "CANARY_PRIVATE_BODY"},
        {
            "test_results": [
                {"check_id": [], "status": [], "exit_code": True, "tree_sha": "b" * 40}
            ]
        },
    ],
)
def test_malformed_coded_result_fails_without_exception_echo(
    seeded: dict[str, Any], payload: dict[str, Any]
) -> None:
    preparation, _capsule = prepared(seeded)
    response = seeded["client"].post(
        "/internal/executions/" + preparation["id"] + "/result",
        headers=seeded["worker"],
        json={**preparation["lease"], "status": "succeeded", "result": payload},
    )
    assert response.status_code == 403, response.text
    assert "CANARY_PRIVATE_BODY" not in response.text


def test_invalidated_grant_stays_retired_after_scope_is_restored(
    seeded: dict[str, Any],
) -> None:
    _preparation, capsule = prepared(seeded)
    body = grant_body(capsule)
    route = "/api/review-capsules/" + capsule["id"] + "/grant"
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).status_code
        == 200
    )
    with seeded["db"].transaction() as session:
        run = session.get(Run, seeded["run"]["id"])
        original = run.snapshot["review_context_selection"]
        run.snapshot = {**run.snapshot, "review_context_selection": None}
    listing = "/api/runs/" + seeded["run"]["id"] + "/review-capsules"
    response = seeded["client"].get(listing, headers=seeded["admin"])
    assert response.json()["items"][0]["grant"]["state"] == "invalidated"
    with seeded["db"].transaction() as session:
        run = session.get(Run, seeded["run"]["id"])
        run.snapshot = {**run.snapshot, "review_context_selection": original}
    response = seeded["client"].get(listing, headers=seeded["admin"])
    assert response.json()["items"][0]["grant"]["state"] == "invalidated", response.text
    assert (
        seeded["client"].post(route, headers=seeded["admin"], json=body).json()["code"]
        == "GRANT_INVALIDATED"
    )


def test_legacy_run_creation_replay_keeps_pre_migration_hash(
    seeded: dict[str, Any],
) -> None:
    from adf_api.models import Idempotency
    from adf_api.privacy import digest

    with seeded["db"].transaction() as session:
        stored = session.get(Idempotency, "admin:/api/runs:run-one")
        stored.request_hash = digest({**seeded["run_body"], "plan": None})
    response = seeded["client"].post(
        "/api/runs",
        headers={**seeded["admin"], "Idempotency-Key": "run-one"},
        json=seeded["run_body"],
    )
    assert response.status_code == 201, response.text
    assert response.json()["id"] == seeded["run"]["id"]


def test_source_graph_proposal_cannot_echo_planner_body(seeded: dict[str, Any]) -> None:
    run = source_run(seeded)
    response = seeded["client"].post(
        "/internal/runs/" + run["id"] + "/graph-proposal",
        headers=seeded["orch"],
        json={
            "plan_hash": None,
            "graph_json": {
                "nodes": [
                    {
                        "id": "start",
                        "type": "start",
                        "config": {"text": "CANARY_PRIVATE_BODY"},
                    }
                ]
            },
        },
    )
    assert response.status_code == 403, response.text
    assert response.json()["code"] == "REVIEW_OUTPUT_BLOCKED"
    assert "CANARY_PRIVATE_BODY" not in response.text


def test_source_controls_persist_only_coded_reason(seeded: dict[str, Any]) -> None:
    run = source_run(seeded)
    response = seeded["client"].post(
        "/internal/runs/" + run["id"] + "/control",
        headers=seeded["orch"],
        json={"action": "cancel", "reason": "CANARY_PRIVATE_BODY"},
    )
    assert response.status_code == 200
    response = seeded["client"].get(
        "/internal/orchestrator/commands", headers=seeded["orch"]
    )
    assert "CANARY_PRIVATE_BODY" not in response.text


def test_prepare_requires_the_complete_registered_check_set(
    seeded: dict[str, Any],
) -> None:
    _preparation, capsule = prepared(seeded)
    response = seeded["client"].post(
        "/internal/runs/" + seeded["run"]["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": str(uuid4()),
            "node_id": "__incomplete-checks",
            "attempt": 1,
            "operation": "prepare_review",
            "request": {
                "target_execution_id": capsule["metadata"]["target_execution_id"],
                "tree_sha": "b" * 40,
                "check_ids": [],
            },
        },
    )
    assert response.status_code == 403, response.text
    assert response.json()["code"] == "CHECK_DENIED"


def test_prepare_inherits_exact_ordered_target_provenance(
    seeded: dict[str, Any],
) -> None:
    from adf_api.models import Execution

    _preparation, capsule = prepared(seeded)
    target_id = capsule["metadata"]["target_execution_id"]
    with seeded["db"].transaction() as session:
        target = session.get(Execution, target_id)
        target.request = {
            **target.request,
            "predecessor_commits": ["9" * 40, "8" * 40],
            "execution_base_sha": "7" * 40,
        }
        expected = target.request
    response = seeded["client"].post(
        "/internal/runs/" + seeded["run"]["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": str(uuid4()),
            "node_id": "__bound-provenance",
            "attempt": 1,
            "operation": "prepare_review",
            "request": {
                "target_execution_id": target_id,
                "tree_sha": "b" * 40,
                "predecessor_commits": ["0" * 40],
            },
        },
    )
    assert response.status_code == 201, response.text
    request = response.json()["request"]
    for field in [
        "predecessor_commits",
        "worktree_key",
        "execution_base_sha",
        "git_branch",
        "task_prompt",
    ]:
        assert request[field] == expected[field]
