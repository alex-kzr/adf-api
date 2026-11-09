"""Fencing, redaction, replay, artifacts, reservations and stopped-process evidence."""

import base64
import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from conftest import approve

from adf_api.models import Event, Execution


def allocation(
    seeded: dict[str, Any], operation: str = "agent_task"
) -> tuple[str, dict[str, Any]]:
    approve(seeded)
    client = seeded["client"]
    registration = {
        "worker_id": "test-worker",
        "capabilities": {"mock": {"ready": True}},
        "allowed_roots": ["/home/adf/ai-factory"],
    }
    assert (
        client.post(
            "/internal/workers/register", headers=seeded["worker"], json=registration
        ).status_code
        == 200
    )
    execution_id = str(uuid4())
    response = client.post(
        "/internal/runs/" + seeded["run"]["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": execution_id,
            "node_id": "dev",
            "attempt": 1,
            "operation": operation,
        },
    )
    assert response.status_code == 201, response.text
    claim = client.post(
        "/internal/executions/" + execution_id + "/claim",
        headers=seeded["worker"],
        json={"worker_id": "test-worker"},
    )
    assert claim.status_code == 200, claim.text
    assert claim.json()["newly_claimed"] is True
    return execution_id, {"worker_id": "test-worker", "epoch": claim.json()["epoch"]}


def test_duplicate_claim_and_events_are_exactly_once(seeded: dict[str, Any]) -> None:
    execution_id, lease = allocation(seeded)
    route = "/internal/executions/" + execution_id
    again = (
        seeded["client"]
        .post(
            route + "/claim",
            headers=seeded["worker"],
            json={"worker_id": "test-worker"},
        )
        .json()
    )
    assert again["epoch"] == lease["epoch"]
    assert again["newly_claimed"] is False
    event = {
        "event_id": str(uuid4()),
        "sequence": 1,
        "type": "output",
        "payload": {"text": "safe"},
    }
    body = {**lease, "events": [event]}
    first = seeded["client"].post(
        route + "/events", headers=seeded["worker"], json=body
    )
    second = seeded["client"].post(
        route + "/events", headers=seeded["worker"], json=body
    )
    assert first.status_code == second.status_code == 200
    assert (
        first.json()["items"][0]["run_sequence"]
        == second.json()["items"][0]["run_sequence"]
    )
    conflict = seeded["client"].post(
        route + "/events",
        headers=seeded["worker"],
        json={**lease, "events": [{**event, "payload": {"text": "changed"}}]},
    )
    assert conflict.status_code == 409


def test_expired_lease_is_uncertain_and_cannot_reassign(seeded: dict[str, Any]) -> None:
    execution_id, lease = allocation(seeded)
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.lease_expires_at = (datetime.now(UTC) - timedelta(seconds=60)).isoformat()
    route = "/internal/executions/" + execution_id
    assert (
        seeded["client"]
        .post(route + "/heartbeat", headers=seeded["worker"], json=lease)
        .json()["code"]
        == "EXECUTION_UNCERTAIN"
    )
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None and row.status == "uncertain"
    assert (
        seeded["client"]
        .post(
            route + "/claim",
            headers=seeded["worker"],
            json={"worker_id": "test-worker"},
        )
        .status_code
        == 409
    )
    assert (
        seeded["client"]
        .post(
            route + "/result",
            headers=seeded["worker"],
            json={**lease, "status": "succeeded", "result": {}},
        )
        .status_code
        == 409
    )
    assert (
        seeded["client"]
        .post(
            route + "/reconcile",
            headers=seeded["worker"],
            json={
                **lease,
                "process_stopped": True,
                "evidence": {
                    "journal_id": "execution-journal",
                    "worktree_lock_reacquired": True,
                },
            },
        )
        .status_code
        == 200
    )


@pytest.mark.parametrize("operation", ["git_commit", "integrate"])
def test_uncertain_git_effect_cannot_be_resolved_by_process_death_alone(
    seeded: dict[str, Any], operation: str
) -> None:
    execution_id, lease = allocation(seeded)
    route = "/internal/executions/" + execution_id
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.operation = operation
    response = seeded["client"].post(
        route + "/result", headers=seeded["worker"],
        json={**lease, "status": "uncertain", "result": {"error_code": "EXECUTION_UNCERTAIN"}},
    )
    assert response.status_code == 200 and response.json()["terminal"] is False
    response = seeded["client"].post(
        route + "/reconcile", headers=seeded["worker"],
        json={**lease, "process_stopped": True, "evidence": {
            "journal_id": "execution-journal", "worktree_lock_reacquired": True,
        }},
    )
    assert response.status_code == 409 and response.json()["code"] == "EXECUTION_UNCERTAIN"
    with seeded["db"].transaction() as session:
        assert session.get(Execution, execution_id).status == "uncertain"


@pytest.mark.parametrize("operation", ["git_commit", "integrate"])
def test_uncertain_git_rejects_late_terminal_result_and_allows_exact_replay(
    seeded: dict[str, Any], operation: str
) -> None:
    execution_id, lease = allocation(seeded)
    route = "/internal/executions/" + execution_id + "/result"
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.operation = operation
    body = {**lease, "status": "uncertain", "result": {"error_code": "EXECUTION_UNCERTAIN"}}
    first = seeded["client"].post(route, headers=seeded["worker"], json=body)
    replay = seeded["client"].post(route, headers=seeded["worker"], json=body)
    assert first.status_code == replay.status_code == 200
    assert first.json() == replay.json() and replay.json()["terminal"] is False
    for status in ("failed", "cancelled"):
        response = seeded["client"].post(
            route, headers=seeded["worker"],
            json={**lease, "status": status, "result": {"process_stopped": True}},
        )
        assert response.status_code == 409 and response.json()["code"] == "EXECUTION_UNCERTAIN"
    changed = seeded["client"].post(
        route, headers=seeded["worker"],
        json={**lease, "status": "uncertain", "result": {"error_code": "OTHER"}},
    )
    assert changed.status_code == 409 and changed.json()["code"] == "IDEMPOTENCY_CONFLICT"
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None and row.status == "uncertain" and row.result == body["result"]


@pytest.mark.parametrize("operation", ["git_commit", "integrate"])
@pytest.mark.parametrize("route_name", ["result", "reconcile"])
def test_expired_git_is_marked_uncertain_before_late_mutation(
    seeded: dict[str, Any], operation: str, route_name: str
) -> None:
    execution_id, lease = allocation(seeded)
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.operation = operation
        row.lease_expires_at = (datetime.now(UTC) - timedelta(seconds=60)).isoformat()
    body = (
        {**lease, "status": "failed", "result": {"process_stopped": True}}
        if route_name == "result"
        else {**lease, "process_stopped": True, "evidence": {
            "journal_id": "synthetic", "worktree_lock_reacquired": True,
        }}
    )
    response = seeded["client"].post(
        f"/internal/executions/{execution_id}/{route_name}", headers=seeded["worker"], json=body
    )
    assert response.status_code == 409 and response.json()["code"] == "EXECUTION_UNCERTAIN"
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None and row.status == "uncertain"


def test_terminal_git_result_replay_survives_expiry(seeded: dict[str, Any]) -> None:
    execution_id, lease = allocation(seeded)
    route = f"/internal/executions/{execution_id}/result"
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.operation = "git_commit"
    body = {**lease, "status": "failed", "result": {"process_stopped": True}}
    first = seeded["client"].post(route, headers=seeded["worker"], json=body)
    assert first.status_code == 200 and first.json()["terminal"] is True
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.lease_expires_at = (datetime.now(UTC) - timedelta(seconds=60)).isoformat()
    replay = seeded["client"].post(route, headers=seeded["worker"], json=body)
    assert replay.status_code == 200 and replay.json() == first.json()


def test_admin_acknowledges_unknown_git_before_worker_confirms_stop(seeded: dict[str, Any]) -> None:
    execution_id, lease = allocation(seeded)
    route = f"/internal/executions/{execution_id}"
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.operation = "integrate"
    identity = {"pid": 123, "start_ticks": 42, "pgid": 123, "session_id": 123, "journal_id": "fixture.json"}
    heartbeat = seeded["client"].post(route + "/heartbeat", headers=seeded["worker"],
                                       json={**lease, "process_identity": identity})
    assert heartbeat.status_code == 200
    unknown = {"error_code": "EXECUTION_UNCERTAIN"}
    assert seeded["client"].post(route + "/result", headers=seeded["worker"],
                                  json={**lease, "status": "uncertain", "result": unknown}).status_code == 200
    public = seeded["client"].get(f"/api/executions/{execution_id}", headers=seeded["admin"]).json()
    body = {"expected_epoch": lease["epoch"], "expected_revision": public["revision"],
            "acknowledge_unknown_effect": True}
    decision_route = f"/api/executions/{execution_id}/acknowledge-unknown-git"
    assert seeded["client"].post(decision_route, headers=seeded["worker"], json=body).status_code == 401
    assert seeded["client"].post(decision_route, headers={**seeded["admin"], "Idempotency-Key": "stale"},
                                  json={**body, "expected_revision": body["expected_revision"] + 1}).status_code == 409
    headers = {**seeded["admin"], "Idempotency-Key": "decision"}
    first = seeded["client"].post(decision_route, headers=headers, json=body)
    assert first.status_code == 202 and first.json()["status"] == "pending_worker"
    assert seeded["client"].post(decision_route, headers=headers, json=body).json() == first.json()
    fenced = seeded["client"].post(
        "/api/idempotency/fence", headers=seeded["admin"],
        json={"method": "POST", "path": decision_route, "key": "decision"},
    )
    assert fenced.status_code == 200 and fenced.json()["status"] == "completed"
    run = seeded["client"].get(f"/api/runs/{seeded['run']['id']}", headers=seeded["admin"]).json()
    assert run["cancel_requested"] is True
    control_response = seeded["client"].get(route + "/control", headers=seeded["worker"], params=lease)
    assert control_response.status_code == 200
    assert control_response.json()["git_unknown_decision_id"] == first.json()["decision_id"]
    proof = {**identity, "child_group_stopped": True, "worktree_lock_reacquired": True,
             "git_unknown_decision_id": first.json()["decision_id"]}
    denied = seeded["client"].post(route + "/reconcile", headers=seeded["worker"],
                                  json={**lease, "process_stopped": True, "evidence": {**proof, "git_unknown_decision_id": str(uuid4())}})
    assert denied.status_code == 409 and denied.json()["code"] == "EXECUTION_UNCERTAIN"
    denied = seeded["client"].post(route + "/reconcile", headers=seeded["worker"],
                                  json={**lease, "process_stopped": True, "evidence": {**proof, "child_group_stopped": False}})
    assert denied.status_code == 409 and denied.json()["code"] == "PROCESS_PROOF_REQUIRED"
    stopped = seeded["client"].post(route + "/reconcile", headers=seeded["worker"],
                                    json={**lease, "process_stopped": True, "evidence": proof})
    assert stopped.status_code == 200 and stopped.json()["status"] == "cancelled"
    replay = seeded["client"].post(route + "/reconcile", headers=seeded["worker"],
                                   json={**lease, "process_stopped": True, "evidence": proof})
    assert replay.status_code == 200 and replay.json() == stopped.json()
    final = seeded["client"].get(f"/api/executions/{execution_id}", headers=seeded["admin"]).json()
    assert final["result"]["git_effect"] == "unknown" and final["result"]["previous_result"] == unknown


def test_acknowledgement_cannot_resolve_changed_execution(seeded: dict[str, Any]) -> None:
    execution_id, lease = allocation(seeded)
    route = f"/internal/executions/{execution_id}"
    identity = {"pid": 123, "start_ticks": 42, "pgid": 123, "session_id": 123, "journal_id": "fixture.json"}
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.operation = "git_commit"
    assert seeded["client"].post(route + "/heartbeat", headers=seeded["worker"],
                                  json={**lease, "process_identity": identity}).status_code == 200
    assert seeded["client"].post(route + "/result", headers=seeded["worker"],
                                  json={**lease, "status": "uncertain", "result": {"error_code": "EXECUTION_UNCERTAIN"}}).status_code == 200
    public = seeded["client"].get(f"/api/executions/{execution_id}", headers=seeded["admin"]).json()
    body = {"expected_epoch": lease["epoch"], "expected_revision": public["revision"], "acknowledge_unknown_effect": True}
    decision = seeded["client"].post(f"/api/executions/{execution_id}/acknowledge-unknown-git",
        headers={**seeded["admin"], "Idempotency-Key": "decision"}, json=body)
    assert decision.status_code == 202
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.revision += 1
    proof = {**identity, "child_group_stopped": True, "worktree_lock_reacquired": True,
             "git_unknown_decision_id": decision.json()["decision_id"]}
    response = seeded["client"].post(route + "/reconcile", headers=seeded["worker"],
                                     json={**lease, "process_stopped": True, "evidence": proof})
    assert response.status_code == 409 and response.json()["code"] == "EXECUTION_UNCERTAIN"


def test_empty_uncertain_replay_preserves_pending_git_acknowledgement(seeded: dict[str, Any]) -> None:
    execution_id, lease = allocation(seeded)
    route = f"/internal/executions/{execution_id}"
    identity = {"pid": 123, "start_ticks": 42, "pgid": 123, "session_id": 123, "journal_id": "fixture.json"}
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None
        row.operation = "git_commit"
    assert seeded["client"].post(route + "/heartbeat", headers=seeded["worker"],
                                  json={**lease, "process_identity": identity}).status_code == 200
    unknown = {**lease, "status": "uncertain", "result": {}}
    assert seeded["client"].post(route + "/result", headers=seeded["worker"], json=unknown).status_code == 200
    public = seeded["client"].get(f"/api/executions/{execution_id}", headers=seeded["admin"]).json()
    body = {"expected_epoch": lease["epoch"], "expected_revision": public["revision"], "acknowledge_unknown_effect": True}
    decision = seeded["client"].post(f"/api/executions/{execution_id}/acknowledge-unknown-git",
        headers={**seeded["admin"], "Idempotency-Key": "decision"}, json=body)
    assert decision.status_code == 202
    assert seeded["client"].post(route + "/result", headers=seeded["worker"], json=unknown).status_code == 200
    control_response = seeded["client"].get(route + "/control", headers=seeded["worker"], params=lease)
    assert control_response.json()["git_unknown_decision_id"] == decision.json()["decision_id"]


def test_stale_epoch_and_process_identity_denied(seeded: dict[str, Any]) -> None:
    execution_id, lease = allocation(seeded)
    route = "/internal/executions/" + execution_id
    assert (
        seeded["client"]
        .post(
            route + "/heartbeat", headers=seeded["worker"], json={**lease, "epoch": 2}
        )
        .json()["code"]
        == "LEASE_STALE"
    )
    identity = {"pid": 123, "start_ticks": 10000, "pgid": 123}
    assert (
        seeded["client"]
        .post(
            route + "/heartbeat",
            headers=seeded["worker"],
            json={**lease, "process_identity": identity},
        )
        .status_code
        == 200
    )
    assert (
        seeded["client"]
        .post(
            route + "/result",
            headers=seeded["worker"],
            json={**lease, "status": "failed", "result": {"process_stopped": False}},
        )
        .status_code
        == 409
    )
    assert (
        seeded["client"]
        .post(
            route + "/reconcile",
            headers=seeded["worker"],
            json={
                **lease,
                "process_stopped": True,
                "evidence": {
                    "journal_id": "journal",
                    "worktree_lock_reacquired": True,
                    "pid": 124,
                    "start_ticks": 10000,
                    "pgid": 124,
                },
            },
        )
        .status_code
        == 409
    )


def test_result_before_ack_is_idempotent_and_terminal_immutable(
    seeded: dict[str, Any],
) -> None:
    execution_id, lease = allocation(seeded)
    route = "/internal/executions/" + execution_id + "/result"
    body = {
        **lease,
        "status": "succeeded",
        "result": {"tree_sha": "b" * 40, "usage": {"input_tokens": None, "cost": None}},
    }
    assert (
        seeded["client"]
        .post(route, headers=seeded["worker"], json=body)
        .json()["persisted"]
        is True
    )
    assert (
        seeded["client"].post(route, headers=seeded["worker"], json=body).status_code
        == 200
    )
    assert (
        seeded["client"]
        .post(route, headers=seeded["worker"], json={**body, "status": "failed"})
        .status_code
        == 409
    )


def test_mock_rejection_result_replays_as_the_same_terminal_failure(
    seeded: dict[str, Any],
) -> None:
    execution_id, lease = allocation(seeded)
    route = "/internal/executions/" + execution_id + "/result"
    body = {**lease, "status": "failed", "result": {"error_code": "MOCK_ONLY_REJECTED"}}
    first = seeded["client"].post(route, headers=seeded["worker"], json=body)
    replay = seeded["client"].post(route, headers=seeded["worker"], json=body)
    expected = {"persisted": True, "terminal": True, "execution_id": execution_id, "status": "failed"}
    assert first.status_code == replay.status_code == 200
    assert first.json() == replay.json() == expected
    changed = seeded["client"].post(route, headers=seeded["worker"], json={**body, "result": {"error_code": "OTHER"}})
    assert changed.status_code == 409


def test_cancel_during_result_preserves_commit_but_cancels(
    seeded: dict[str, Any],
) -> None:
    execution_id, lease = allocation(seeded)
    seeded["client"].post(
        "/api/runs/" + seeded["run"]["id"] + "/cancel",
        headers={**seeded["admin"], "Idempotency-Key": "cancel"},
    )
    response = seeded["client"].post(
        "/internal/executions/" + execution_id + "/result",
        headers=seeded["worker"],
        json={
            **lease,
            "status": "succeeded",
            "result": {"commit_sha": "c" * 40, "process_stopped": True},
        },
    )
    assert response.json()["status"] == "cancelled"
    with seeded["db"].transaction() as session:
        row = session.get(Execution, execution_id)
        assert row is not None and row.result["commit_sha"] == "c" * 40


def test_event_and_artifact_secret_redaction_and_safe_download(
    seeded: dict[str, Any],
) -> None:
    execution_id, lease = allocation(seeded)
    route = "/internal/executions/" + execution_id
    sentinel = seeded["settings"].admin_token
    event = {
        "event_id": str(uuid4()),
        "sequence": 1,
        "type": "output",
        "payload": {"text": "sentinel " + sentinel, "authorization": sentinel},
    }
    response = seeded["client"].post(
        route + "/events", headers=seeded["worker"], json={**lease, "events": [event]}
    )
    assert response.status_code == 200 and sentinel not in response.text
    content = ("sentinel " + sentinel).encode()
    artifact = seeded["client"].post(
        route + "/artifacts",
        headers=seeded["worker"],
        json={
            **lease,
            "artifact_id": str(uuid4()),
            "kind": "log",
            "media_type": "text/plain",
            "content_base64": base64.b64encode(content).decode(),
            "checksum": hashlib.sha256(content).hexdigest(),
        },
    )
    assert artifact.status_code == 201, artifact.text
    route = "/api/artifacts/" + artifact.json()["id"] + "/content"
    assert seeded["client"].get(route).status_code == 401
    download = seeded["client"].get(route, headers=seeded["admin"])
    assert sentinel not in download.text
    assert "storage_key" not in artifact.json()
    assert download.headers["content-disposition"].startswith("attachment")


def test_pause_stops_dispatch_and_completion_requires_integration(
    seeded: dict[str, Any],
) -> None:
    route = "/api/runs/" + seeded["run"]["id"]
    seeded["client"].post(
        route + "/pause", headers={**seeded["admin"], "Idempotency-Key": "pause"}
    )
    execution = seeded["client"].post(
        "/internal/runs/" + seeded["run"]["id"] + "/executions",
        headers=seeded["orch"],
        json={
            "execution_id": str(uuid4()),
            "node_id": "dev",
            "attempt": 1,
            "operation": "repo_inspect",
        },
    )
    assert (
        execution.status_code == 409 and execution.json()["code"] == "CONTROL_PENDING"
    )
    seeded["client"].post(
        route + "/resume", headers={**seeded["admin"], "Idempotency-Key": "resume"}
    )
    seeded["client"].post(
        "/internal/runs/" + seeded["run"]["id"] + "/transition",
        headers=seeded["orch"],
        json={"status": "running"},
    )
    response = seeded["client"].post(
        "/internal/runs/" + seeded["run"]["id"] + "/transition",
        headers=seeded["orch"],
        json={"status": "completed"},
    )
    assert (
        response.status_code == 409 and response.json()["code"] == "EVIDENCE_REQUIRED"
    )


def test_final_cancel_closes_nodes_only_after_stopped_proof_and_replays_sse(
    seeded: dict[str, Any],
) -> None:
    import json

    client, run_id = seeded["client"], seeded["run"]["id"]
    execution_id, lease = allocation(seeded)
    internal = "/internal/runs/" + run_id
    public = "/api/runs/" + run_id
    client.post(
        internal + "/transition", headers=seeded["orch"], json={"status": "running"}
    )
    prior = client.post(
        internal + "/nodes",
        headers=seeded["orch"],
        json={
            "node_id": "start",
            "attempt": 1,
            "status": "succeeded",
            "result": {"status": "succeeded", "evidence": "prior-success"},
        },
    ).json()
    dispatched = client.post(
        internal + "/nodes",
        headers=seeded["orch"],
        json={
            "node_id": "dev",
            "attempt": 1,
            "status": "dispatched",
            "result": {"execution_id": execution_id, "retained": "dispatch-metadata"},
        },
    ).json()
    prior_terminal = {}
    for status in ["failed", "cancelled", "skipped"]:
        node_id = "__prior_" + status
        prior_terminal[node_id] = client.post(
            internal + "/nodes",
            headers=seeded["orch"],
            json={
                "node_id": node_id,
                "attempt": 2,
                "status": status,
                "result": {"status": status, "preserved": "terminal-evidence"},
            },
        ).json()
    # A waiting node without any execution must close without invented process evidence.
    waiting = client.post(
        internal + "/nodes",
        headers=seeded["orch"],
        json={
            "node_id": "__waiting",
            "attempt": 1,
            "status": "waiting_approval",
            "result": {"approval_id": "pending-reference"},
        },
    ).json()
    worker_route = "/internal/executions/" + execution_id
    identity = {
        "pid": 123,
        "start_ticks": 900,
        "pgid": 123,
        "session_id": 123,
        "journal_id": "synthetic-supervisor",
    }
    assert (
        client.post(
            worker_route + "/heartbeat",
            headers=seeded["worker"],
            json={**lease, "process_identity": identity},
        ).status_code
        == 200
    )
    assert (
        client.post(
            public + "/cancel", headers={**seeded["admin"], "Idempotency-Key": "cancel"}
        ).status_code
        == 202
    )
    before = client.get(public, headers=seeded["admin"]).json()
    rejected = client.post(
        internal + "/transition", headers=seeded["orch"], json={"status": "cancelled"}
    )
    assert (
        rejected.status_code == 409 and rejected.json()["code"] == "EXECUTIONS_ACTIVE"
    )
    after_rejection = client.get(public, headers=seeded["admin"]).json()
    assert after_rejection["event_sequence"] == before["event_sequence"]
    assert (
        after_rejection["nodes"] == before["nodes"]
        and after_rejection["status"] == "running"
    )
    unsafe_result = client.post(
        worker_route + "/result",
        headers=seeded["worker"],
        json={**lease, "status": "cancelled", "result": {"process_stopped": False}},
    )
    assert unsafe_result.json()["code"] == "PROCESS_PROOF_REQUIRED"
    proof = {
        "process_stopped": True,
        "error_code": "CANCEL_REQUESTED",
        "commit_sha": "c" * 40,
    }
    assert (
        client.post(
            worker_route + "/result",
            headers=seeded["worker"],
            json={**lease, "status": "cancelled", "result": proof},
        ).status_code
        == 200
    )
    pre_final = client.get(public, headers=seeded["admin"]).json()
    final = client.post(
        internal + "/transition",
        headers=seeded["orch"],
        json={"status": "cancelled", "result": {"error_code": "CANCELLED"}},
    )
    assert final.status_code == 200, final.text
    snapshot = client.get(public, headers=seeded["admin"]).json()
    assert snapshot["status"] == "cancelled"
    nodes = {item["node_id"]: item for item in snapshot["nodes"]}
    assert nodes["start"] == prior
    assert all(
        nodes[node_id] == evidence for node_id, evidence in prior_terminal.items()
    )
    assert (
        nodes["dev"]["status"] == "cancelled"
        and nodes["dev"]["revision"] == dispatched["revision"] + 1
    )
    assert (
        nodes["dev"]["result"]["execution_id"] == execution_id
        and nodes["dev"]["result"]["result"] == proof
    )
    assert nodes["dev"]["result"]["retained"] == "dispatch-metadata"
    assert (
        nodes["__waiting"]["status"] == "cancelled"
        and nodes["__waiting"]["revision"] == waiting["revision"] + 1
    )
    assert (
        "process_stopped" not in nodes["__waiting"]["result"]
        and "result" not in nodes["__waiting"]["result"]
    )
    assert not any(
        item["status"] in {"dispatched", "running", "waiting_approval"}
        for item in snapshot["nodes"]
    )
    events = client.get(
        public + "/event-history",
        headers=seeded["admin"],
        params={"after": pre_final["event_sequence"]},
    ).json()["items"]
    assert [item["type"] for item in events] == [
        "node.status_changed",
        "node.status_changed",
        "run.status_changed",
    ]
    assert all(item["payload"]["status"] == "cancelled" for item in events)
    replay = client.post(
        internal + "/transition",
        headers=seeded["orch"],
        json={"status": "cancelled", "result": {"error_code": "CANCELLED"}},
    )
    assert replay.status_code == 200
    unchanged = client.get(public, headers=seeded["admin"]).json()
    assert (
        unchanged["event_sequence"] == snapshot["event_sequence"]
        and unchanged["nodes"] == snapshot["nodes"]
    )
    sse = client.get(
        public + "/events",
        headers={**seeded["admin"], "Last-Event-ID": str(pre_final["event_sequence"])},
    )
    data = [
        json.loads(line[6:])
        for line in sse.text.splitlines()
        if line.startswith("data: ")
    ]
    assert [item["event_id"] for item in data] == [item["event_id"] for item in events]
    assert (
        data[-1]["type"] == "run.status_changed"
        and data[-1]["payload"]["status"] == "cancelled"
    )
    terminal_rewrite = client.post(
        internal + "/nodes",
        headers=seeded["orch"],
        json={"node_id": "dev", "attempt": 1, "status": "succeeded", "result": {}},
    )
    assert terminal_rewrite.json()["code"] == "NODE_TERMINAL"


def test_worker_event_masks_json_encoded_credentials_before_persistence(
    seeded: dict[str, Any],
) -> None:
    execution_id, lease = allocation(seeded)
    event_id = str(uuid4())
    payload = json.dumps({"token": "synthetic secret with spaces", "input_tokens": 7})
    event = {
        "event_id": event_id,
        "sequence": 1,
        "type": "output",
        "payload": {"text": payload},
    }
    response = seeded["client"].post(
        "/internal/executions/" + execution_id + "/events",
        headers=seeded["worker"],
        json={**lease, "events": [event]},
    )
    assert response.status_code == 200
    assert "synthetic secret with spaces" not in response.text
    with seeded["db"].transaction() as session:
        saved = session.get(Event, event_id)
        assert saved is not None
        assert json.loads(saved.payload["text"]) == {
            "token": "[REDACTED]",
            "input_tokens": 7,
        }


def test_new_run_after_unknown_git_stop_requires_task_reset(seeded):
    client = seeded['client']
    eid, lease = allocation(seeded)
    internal = '/internal/executions/' + eid
    identity = {'pid': 321, 'start_ticks': 12, 'pgid': 321, 'session_id': 321, 'journal_id': 'review.json'}
    with seeded['db'].transaction() as session:
        session.get(Execution, eid).operation = 'integrate'
    assert client.post(internal + '/heartbeat', headers=seeded['worker'], json={**lease, 'process_identity': identity}).status_code == 200
    assert client.post(internal + '/result', headers=seeded['worker'], json={**lease, 'status': 'uncertain', 'result': {'reason': 'unknown'}}).status_code == 200
    execution = client.get('/api/executions/' + eid, headers=seeded['admin']).json()
    decision = client.post('/api/executions/' + eid + '/acknowledge-unknown-git', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={'expected_epoch': lease['epoch'], 'expected_revision': execution['revision'], 'acknowledge_unknown_effect': True})
    assert decision.status_code == 202
    proof = {**identity, 'child_group_stopped': True, 'worktree_lock_reacquired': True, 'git_unknown_decision_id': decision.json()['decision_id']}
    assert client.post(internal + '/reconcile', headers=seeded['worker'], json={**lease, 'process_stopped': True, 'evidence': proof}).status_code == 200
    run_id = seeded['run']['id']
    response = client.post('/internal/runs/' + run_id + '/transition', headers=seeded['orch'], json={'status': 'cancelled'})
    assert response.status_code == 200, response.text
    response = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json=seeded['run_body'])
    assert response.status_code == 409 and response.json()['code'] == 'INVALID_STATE'
    task_path = '/api/tasks/' + seeded['task']['id']
    task = client.get(task_path, headers=seeded['admin']).json()
    reset = client.patch(task_path, headers={**seeded['admin'], 'If-Match': str(task['revision'])}, json={'status': 'ready'})
    assert reset.status_code == 200, reset.text
    response = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json=seeded['run_body'])
    assert response.status_code == 409 and response.json()['code'] == 'UNKNOWN_GIT_EFFECT'
    details = response.json()['details']
    assert details['run_ids'] == [run_id]
    with seeded['db'].transaction() as session:
        session.get(Execution, eid).revision += 1
    stale = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={**seeded['run_body'], 'unknown_git_ack': details['ack']})
    assert stale.status_code == 409 and stale.json()['code'] == 'UNKNOWN_GIT_EFFECT'
    assert stale.json()['details']['ack'] != details['ack']
    accepted = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={**seeded['run_body'], 'unknown_git_ack': stale.json()['details']['ack']})
    assert accepted.status_code == 201, accepted.text


def test_child_task_in_earlier_run_warns_before_replacement(seeded):
    client = seeded['client']
    child = client.post('/api/tasks', headers=seeded['admin'], json={'project_id': seeded['project']['id'], 'parent_id': seeded['task']['id'], 'title': 'Synthetic child', 'description': 'Synthetic child task', 'expected_files': ['src/a.py'], 'status': 'ready'})
    assert child.status_code == 201, child.text
    child_id = child.json()['id']
    execution_id, lease = allocation(seeded)
    route = '/internal/executions/' + execution_id
    identity = {'pid': 321, 'start_ticks': 12, 'pgid': 321, 'session_id': 321, 'journal_id': 'review.json'}
    with seeded['db'].transaction() as session:
        row = session.get(Execution, execution_id)
        row.operation = 'git_commit'
        row.request = {**row.request, 'task_id': child_id}
    assert client.post(route + '/heartbeat', headers=seeded['worker'], json={**lease, 'process_identity': identity}).status_code == 200
    assert client.post(route + '/result', headers=seeded['worker'], json={**lease, 'status': 'uncertain', 'result': {'reason': 'unknown'}}).status_code == 200
    execution = client.get('/api/executions/' + execution_id, headers=seeded['admin']).json()
    decision = client.post('/api/executions/' + execution_id + '/acknowledge-unknown-git', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={'expected_epoch': lease['epoch'], 'expected_revision': execution['revision'], 'acknowledge_unknown_effect': True})
    assert decision.status_code == 202
    proof = {**identity, 'child_group_stopped': True, 'worktree_lock_reacquired': True, 'git_unknown_decision_id': decision.json()['decision_id']}
    assert client.post(route + '/reconcile', headers=seeded['worker'], json={**lease, 'process_stopped': True, 'evidence': proof}).status_code == 200
    stopped = client.post('/internal/runs/' + seeded['run']['id'] + '/transition', headers=seeded['orch'], json={'status': 'cancelled'})
    assert stopped.status_code == 200, stopped.text
    response = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={**seeded['run_body'], 'task_id': child_id})
    assert response.status_code == 409 and response.json()['code'] == 'UNKNOWN_GIT_EFFECT', response.text
    acknowledgement = response.json()['details']['ack']
    unrelated = client.post('/api/tasks', headers=seeded['admin'], json={'project_id': seeded['project']['id'], 'title': 'Unrelated synthetic task', 'description': 'Different task', 'expected_files': ['src/b.py'], 'status': 'ready'})
    assert unrelated.status_code == 201, unrelated.text
    other = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={**seeded['run_body'], 'task_id': unrelated.json()['id']})
    assert other.status_code == 201, other.text
    with seeded['db'].transaction() as session:
        session.get(Execution, execution_id).revision += 1
    retry = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={**seeded['run_body'], 'task_id': child_id, 'unknown_git_ack': acknowledgement})
    assert retry.status_code == 409 and retry.json()['code'] == 'UNKNOWN_GIT_EFFECT'
    assert retry.json()['details']['ack'] != acknowledgement
    accepted = client.post('/api/runs', headers={**seeded['admin'], 'Idempotency-Key': str(uuid4())}, json={**seeded['run_body'], 'task_id': child_id, 'unknown_git_ack': retry.json()['details']['ack']})
    assert accepted.status_code == 201, accepted.text
