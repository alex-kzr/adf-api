"""Synthetic durable human protocol; no operational DB, provider or credentials."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from adf_api.errors import DomainError
from adf_api.human_review import (
    GitObservation,
    HumanDecision,
    HumanReviewLedger,
    PilotSpec,
    PreviewMetadata,
)

NOW = datetime(2026, 10, 15, 12, tzinfo=UTC)


def spec() -> dict[str, Any]:
    return {
        "protocol": "human-exact-tree-v1",
        "mode": "offline-synthetic",
        "run_id": str(uuid4()),
        "project_id": str(uuid4()),
        "root_base_sha": "a" * 40,
        "policy_sha256": "b" * 64,
        "workflow_sha256": "c" * 64,
        "deadline_at": (NOW + timedelta(hours=1)).isoformat(),
        "trusted_non_sensitive": True,
        "python_stdlib_only": True,
        "integration_criteria_sha256": "d" * 64,
        "integration_checks_sha256": "e" * 64,
        "integration_scope_sha256": "f" * 64,
        "tasks": [
            {
                "task_id": str(uuid4()),
                "producer_execution_id": str(uuid4()),
                "criteria_sha256": "1" * 64,
                "checks_sha256": "2" * 64,
                "scope_sha256": "0" * 64,
            }
        ],
    }


def metadata(body: dict[str, Any], **changes: Any) -> PreviewMetadata:
    task = body["tasks"][0]
    return PreviewMetadata.model_validate(
        {
            "protocol": "human-exact-tree-v1",
            "preview_id": str(uuid4()),
            "run_id": body["run_id"],
            "phase": "task",
            "task_id": task["task_id"],
            "producer_execution_id": task["producer_execution_id"],
            "producer_epoch": 1,
            "writers_stopped": True,
            "root_base_sha": body["root_base_sha"],
            "base_tree_sha": "3" * 40,
            "tree_sha": "4" * 40,
            "check_tree_sha": "4" * 40,
            "criteria_sha256": task["criteria_sha256"],
            "checks_sha256": task["checks_sha256"],
            "scope_sha256": task["scope_sha256"],
            "check_results_sha256": "5" * 64,
            "checks_passed": True,
            "preview_sha256": "6" * 64,
            "selected_paths": 2,
            "version_count": 3,
            "serialized_bytes": 1200,
            "ordered_task_commits": [],
            **changes,
        }
    )


@pytest.fixture
def case(tmp_path: Path) -> tuple[HumanReviewLedger, dict[str, Any], list[datetime]]:
    clock = [NOW]
    ledger = HumanReviewLedger(
        "sqlite+pysqlite:///" + str(tmp_path / "pilot.db"), now=lambda: clock[0]
    )
    body = spec()
    ledger.create(PilotSpec.model_validate(body))
    return ledger, body, clock


def publish(case: Any, **changes: Any) -> dict[str, Any]:
    ledger, body, _clock = case
    return ledger.publish(body["run_id"], metadata(body, **changes), str(uuid4()))


def decide(
    case: Any, ticket: dict[str, Any], choice: str = "approve", key: str | None = None
) -> dict[str, Any]:
    ledger, body, _clock = case
    return ledger.decide(
        body["run_id"],
        ticket["id"],
        HumanDecision.model_validate(
            {
                "protocol": "human-exact-tree-v1",
                "revision": ticket["revision"],
                "preview_sha256": ticket["metadata"]["preview_sha256"],
                "binding_sha256": ticket["binding_sha256"],
                "decision": choice,
                "sufficient_context": choice != "needs-context",
                "reason": {
                    "approve": "criteria-met",
                    "reject": "defect",
                    "needs-context": "context-missing",
                }[choice],
            }
        ),
        key or str(uuid4()),
    )


def test_approval_is_typed_durable_and_never_native_authority(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    approved = decide(case, ticket)
    assert approved["state"] == "approved"
    assert approved["decision"]["principal"] == "admin"
    assert approved["native_delivery_complete"] is False
    assert approved["execution_allowed"] is False
    restarted = HumanReviewLedger(ledger.url, now=lambda: NOW)
    assert (
        restarted.view(body["run_id"])["tickets"][0]["decision"] == approved["decision"]
    )


@pytest.mark.parametrize("choice", ["reject", "needs-context"])
def test_nonapproval_never_acquires_git_intent(case: Any, choice: str) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    assert decide(case, ticket, choice)["state"] == choice
    with pytest.raises(DomainError):
        ledger.lease(body["run_id"], ticket["id"])


def test_expiry_at_thirty_minutes_does_not_extend_on_restart(case: Any) -> None:
    ledger, body, clock = case
    ticket = publish(case)
    decide(case, ticket)
    clock[0] += timedelta(minutes=30)
    assert ledger.view(body["run_id"])["tickets"][0]["state"] == "expired"
    with pytest.raises(DomainError):
        ledger.lease(body["run_id"], ticket["id"])


def test_deadline_shortens_ticket_and_immutable_spec_conflicts(case: Any) -> None:
    ledger, body, clock = case
    clock[0] += timedelta(minutes=50)
    ticket = publish(case)
    assert ticket["expires_at"] == body["deadline_at"]
    body["policy_sha256"] = "9" * 64
    with pytest.raises(DomainError):
        ledger.create(PilotSpec.model_validate(body))


def test_idempotent_decision_replay_and_different_body_conflict(case: Any) -> None:
    ticket = publish(case)
    key = str(uuid4())
    first = decide(case, ticket, key=key)
    assert decide(case, ticket, key=key)["decision"] == first["decision"]
    with pytest.raises(DomainError):
        decide(case, ticket, "reject", key=key)


def test_changed_candidate_invalidates_old_approval_and_integration(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    decide(case, ticket)
    publish(case, tree_sha="7" * 40, check_tree_sha="7" * 40, preview_sha256="8" * 64)
    assert ledger.view(body["run_id"])["tickets"][0]["state"] == "invalidated"
    with pytest.raises(DomainError):
        ledger.lease(body["run_id"], ticket["id"])


def test_pause_cancel_invalidate_and_never_resume_on_approval(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    decide(case, ticket)
    ledger.control(body["run_id"], "pause")
    assert ledger.view(body["run_id"])["status"] == "paused"
    with pytest.raises(DomainError):
        ledger.lease(body["run_id"], ticket["id"])
    ledger.control(body["run_id"], "cancel")
    with pytest.raises(DomainError):
        publish(case)


def test_stale_lease_and_cancellation_before_intent_refuse(case: Any) -> None:
    ledger, body, clock = case
    ticket = publish(case)
    decide(case, ticket)
    lease = ledger.lease(body["run_id"], ticket["id"])
    clock[0] += timedelta(seconds=46)
    with pytest.raises(DomainError):
        ledger.begin(body["run_id"], ticket["id"], lease["id"], str(uuid4()))


def test_durable_cutoff_reconciles_published_git_after_cancel(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    decide(case, ticket)
    lease = ledger.lease(body["run_id"], ticket["id"])
    intent = ledger.begin(body["run_id"], ticket["id"], lease["id"], str(uuid4()))
    ledger.control(body["run_id"], "cancel")
    result = ledger.reconcile(
        body["run_id"],
        intent["id"],
        GitObservation(
            ref_sha=intent["commit_sha"],
            commit_exists=True,
            tree_sha=intent["tree_sha"],
            parent_sha=intent["parent_sha"],
        ),
    )
    assert result["state"] == "published"
    assert ledger.view(body["run_id"])["status"] == "cancelled"
    assert (
        ledger.reconcile(
            body["run_id"],
            intent["id"],
            GitObservation(
                ref_sha=intent["commit_sha"],
                commit_exists=True,
                tree_sha=intent["tree_sha"],
                parent_sha=intent["parent_sha"],
            ),
        )
        == result
    )


def test_integration_refuses_before_all_reviewed_task_commits(case: Any) -> None:
    ledger, body, _clock = case
    with pytest.raises(DomainError):
        ledger.publish(
            body["run_id"],
            metadata(body, phase="integration", task_id=None),
            str(uuid4()),
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("selected_paths", 9),
        ("serialized_bytes", 65537),
        ("writers_stopped", False),
        ("checks_passed", False),
        ("check_tree_sha", "9" * 40),
    ],
)
def test_metadata_limits_fail_closed(field: str, value: Any) -> None:
    with pytest.raises(ValidationError):
        metadata(spec(), **{field: value})


def test_pilot_refuses_four_tasks_dependencies_wrong_kind_and_extra_source() -> None:
    body = spec()
    body["tasks"] *= 4
    with pytest.raises(ValidationError):
        PilotSpec.model_validate(body)
    body = spec()
    body["tasks"][0]["dependency_ids"] = []
    with pytest.raises(ValidationError):
        PilotSpec.model_validate(body)
    with pytest.raises(ValidationError):
        HumanDecision.model_validate({"approved": True, "source": "must not enter API"})


@pytest.mark.parametrize(
    "field,value",
    [
        ("checks_sha256", "9" * 64),
        ("scope_sha256", "9" * 64),
        ("producer_execution_id", "00000000-0000-0000-0000-000000000001"),
        ("root_base_sha", "9" * 40),
    ],
)
def test_authoritative_plan_drift_denies_preview(
    case: Any, field: str, value: Any
) -> None:
    with pytest.raises(DomainError):
        publish(case, **{field: value})


def test_closed_metadata_rejects_integer_permission_flags() -> None:
    with pytest.raises(ValidationError):
        metadata(spec(), writers_stopped=1)


def test_constructor_only_routes_require_real_admin_scope(
    case: Any, harness: Any, monkeypatch: Any
) -> None:
    from fastapi.testclient import TestClient

    from adf_api.main import create_app

    ledger, body, _clock = case
    monkeypatch.setenv("ADF_HUMAN_REVIEW_ENABLED", "true")
    assert (
        harness["client"]
        .get("/api/human-review/capability", headers=harness["admin"])
        .status_code
        == 404
    )
    with TestClient(create_app(harness["settings"], harness["db"])) as default_client:
        assert (
            default_client.get(
                "/api/human-review/capability", headers=harness["admin"]
            ).status_code
            == 404
        )
    with TestClient(
        create_app(harness["settings"], harness["db"], human_review=ledger)
    ) as client:
        ticket = publish(case)
        path = (
            f"/api/human-review/pilots/{body['run_id']}/tickets/{ticket['id']}/decision"
        )
        payload = {
            "protocol": "human-exact-tree-v1",
            "revision": 1,
            "preview_sha256": ticket["metadata"]["preview_sha256"],
            "binding_sha256": ticket["binding_sha256"],
            "decision": "approve",
            "sufficient_context": True,
            "reason": "criteria-met",
        }
        for role in ("worker", "orch"):
            assert (
                client.post(
                    path,
                    headers={**harness[role], "Idempotency-Key": str(uuid4())},
                    json=payload,
                ).status_code
                == 401
            )
        rejected = client.post(
            path,
            headers={**harness["admin"], "Idempotency-Key": str(uuid4())},
            json={**payload, "principal": "admin", "source": "PRIVATE_SOURCE_CANARY"},
        )
        assert (
            rejected.status_code == 422 and "PRIVATE_SOURCE_CANARY" not in rejected.text
        )
        accepted = client.post(
            path,
            headers={**harness["admin"], "Idempotency-Key": str(uuid4())},
            json=payload,
        )
        assert (
            accepted.status_code == 200
            and accepted.json()["decision"]["principal"] == "admin"
        )
        assert (
            client.post(
                "/internal/workers/human-review/" + body["run_id"] + "/previews",
                headers={**harness["admin"], "Idempotency-Key": str(uuid4())},
                json=ticket["metadata"],
            ).status_code
            == 401
        )


def test_preparation_lease_requires_accepted_lineage_and_cannot_survive_cancel(
    case: Any,
) -> None:
    ledger, body, _clock = case
    with pytest.raises(DomainError):
        ledger.prepare(body["run_id"], str(uuid4()))
    ticket = publish(case)
    decide(case, ticket)
    lease = ledger.lease(body["run_id"], ticket["id"])
    intent = ledger.begin(body["run_id"], ticket["id"], lease["id"], str(uuid4()))
    ledger.guard(body["run_id"], intent["id"])
    ledger.reconcile(
        body["run_id"],
        intent["id"],
        GitObservation(
            ref_sha=intent["commit_sha"],
            commit_exists=True,
            tree_sha=intent["tree_sha"],
            parent_sha=intent["parent_sha"],
        ),
    )
    preparation = ledger.prepare(body["run_id"], str(uuid4()))
    assert preparation["ordered_task_commits"] == [intent["commit_sha"]]
    ledger.guard(body["run_id"], preparation["id"])
    ledger.control(body["run_id"], "cancel")
    with pytest.raises(DomainError):
        ledger.guard(body["run_id"], preparation["id"])


def test_repair_requires_separate_admin_action_and_is_bounded(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    decide(case, ticket, "reject")
    with pytest.raises(DomainError):
        publish(case, tree_sha="7" * 40, check_tree_sha="7" * 40)
    ledger.repair(body["run_id"], ticket["id"])
    changed = publish(
        case, tree_sha="7" * 40, check_tree_sha="7" * 40, producer_epoch=2
    )
    decide(case, changed, "reject")
    with pytest.raises(DomainError):
        ledger.repair(body["run_id"], changed["id"])


def test_cancelled_uncertain_intent_keeps_single_run_slot(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    decide(case, ticket)
    lease = ledger.lease(body["run_id"], ticket["id"])
    ledger.begin(body["run_id"], ticket["id"], lease["id"], str(uuid4()))
    ledger.control(body["run_id"], "cancel")
    with pytest.raises(DomainError):
        ledger.create(PilotSpec.model_validate(spec()))


def test_symbolic_ref_observation_cannot_count_as_published(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    decide(case, ticket)
    lease = ledger.lease(body["run_id"], ticket["id"])
    intent = ledger.begin(body["run_id"], ticket["id"], lease["id"], str(uuid4()))
    result = ledger.reconcile(
        body["run_id"],
        intent["id"],
        GitObservation(
            ref_sha=intent["commit_sha"],
            commit_exists=True,
            ref_symbolic=True,
            tree_sha=intent["tree_sha"],
            parent_sha=intent["parent_sha"],
        ),
    )
    assert result["state"] == "uncertain"


def test_fresh_repair_requires_a_new_producer_fence(case: Any) -> None:
    ledger, body, _clock = case
    ticket = publish(case)
    decide(case, ticket, "reject")
    ledger.repair(body["run_id"], ticket["id"])
    with pytest.raises(DomainError):
        publish(case, tree_sha="7" * 40, check_tree_sha="7" * 40)


def test_human_protocol_never_enters_operational_run_input() -> None:
    from adf_api.schemas import RunInput

    with pytest.raises(ValidationError):
        RunInput.model_validate(
            {"task_id": str(uuid4()), "review_protocol": "human-exact-tree-v1"}
        )


def test_injected_human_facade_refuses_shared_role_credentials(
    case: Any, harness: Any
) -> None:
    from dataclasses import replace

    from adf_api.main import create_app

    ledger, _body, _clock = case
    settings = replace(
        harness["settings"], worker_token=harness["settings"].admin_token
    )
    with pytest.raises(ValueError, match="HUMAN_SCOPED_AUTH_REQUIRED"):
        create_app(settings, harness["db"], human_review=ledger)


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+pysqlite:///",
        "sqlite+pysqlite:///:memory:",
        "sqlite+pysqlite:///file:?uri=true",
        "sqlite+pysqlite:///file:%3Amemory%3A?uri=true",
        "sqlite+pysqlite:///?check_same_thread=false",
        "sqlite+pysqlite:///:memory:?check_same_thread=false",
        "sqlite+pysqlite:///file::memory:?uri=true&cache=shared",
        "sqlite+pysqlite:///file:pilot?uri=true&mode=memory&cache=shared",
        "sqlite+pysqlite:///file:pilot?mode=memory&uri=true",
    ],
)
def test_offline_store_refuses_ephemeral_sqlite_urls(url: str) -> None:
    with pytest.raises(DomainError) as error:
        HumanReviewLedger(url, now=lambda: NOW)
    assert error.value.code == "OFFLINE_STORE_REQUIRED"


def test_offline_store_accepts_plain_file_url_and_reopens(tmp_path: Path) -> None:
    url = "sqlite+pysqlite:///" + str(tmp_path / "durable.db")
    ledger = HumanReviewLedger(url, now=lambda: NOW)
    body = spec()
    ledger.create(PilotSpec.model_validate(body))
    expected = PilotSpec.model_validate(body).model_dump(mode="json")
    assert (
        HumanReviewLedger(url, now=lambda: NOW).view(body["run_id"])["spec"] == expected
    )


@pytest.mark.parametrize("grant,epoch", [(False, 2), (True, 1)])
def test_same_tree_ticket_cannot_launder_rejection_or_producer_fence(
    case: Any, grant: bool, epoch: int
) -> None:
    ledger, body, clock = case
    rejected = publish(case)
    decide(case, rejected, "reject")
    if grant:
        ledger.repair(body["run_id"], rejected["id"])
    same_tree = publish(case)
    restarted = HumanReviewLedger(ledger.url, now=lambda: clock[0])
    with pytest.raises(DomainError) as error:
        publish(
            (restarted, body, clock),
            tree_sha="7" * 40,
            check_tree_sha="7" * 40,
            producer_epoch=epoch,
        )
    assert error.value.code == "HUMAN_REPAIR_REQUIRED"
    state = restarted.view(body["run_id"])
    assert state["current"][body["tasks"][0]["task_id"]] == same_tree["id"]
    assert len(state["tickets"]) == 2
    assert state["repairs"] == {}


def test_same_tree_tickets_cannot_launder_consumed_fresh_repair(case: Any) -> None:
    ledger, body, clock = case
    rejected = publish(case)
    decide(case, rejected, "reject")
    ledger.repair(body["run_id"], rejected["id"])
    publish(case)
    repaired = publish(
        case, tree_sha="7" * 40, check_tree_sha="7" * 40, producer_epoch=2
    )
    decide(case, repaired, "reject")
    same_tree = publish(
        case, tree_sha="7" * 40, check_tree_sha="7" * 40, producer_epoch=2
    )
    restarted = HumanReviewLedger(ledger.url, now=lambda: clock[0])
    with pytest.raises(DomainError) as error:
        publish(
            (restarted, body, clock),
            tree_sha="8" * 40,
            check_tree_sha="8" * 40,
            producer_epoch=3,
        )
    assert error.value.code == "HUMAN_REPAIR_REQUIRED"
    state = restarted.view(body["run_id"])
    phase = body["tasks"][0]["task_id"]
    assert state["repairs"][phase] == 1
    assert state["current"][phase] == same_tree["id"]
    assert state["execution_allowed"] is False


def test_granted_repair_retains_candidate_fence_across_preview_and_restart(
    case: Any,
) -> None:
    ledger, body, clock = case
    rejected = publish(case)
    decide(case, rejected, "reject")
    ledger.repair(body["run_id"], rejected["id"])
    publish(case)
    repaired = publish(
        case, tree_sha="7" * 40, check_tree_sha="7" * 40, producer_epoch=2
    )
    restarted = HumanReviewLedger(ledger.url, now=lambda: clock[0])
    renewed_case = (restarted, body, clock)
    same_tree = publish(
        renewed_case, tree_sha="7" * 40, check_tree_sha="7" * 40, producer_epoch=2
    )
    assert same_tree["id"] != repaired["id"]
    for tree, epoch in (("7" * 40, 1), ("8" * 40, 3)):
        with pytest.raises(DomainError) as error:
            publish(
                renewed_case, tree_sha=tree, check_tree_sha=tree, producer_epoch=epoch
            )
        assert error.value.code == "HUMAN_REPAIR_REQUIRED"


def test_repair_grant_uses_retained_rejection_after_same_tree_ticket(case: Any) -> None:
    ledger, body, clock = case
    rejected = publish(case)
    decide(case, rejected, "reject")
    publish(case)
    restarted = HumanReviewLedger(ledger.url, now=lambda: clock[0])
    restarted.repair(body["run_id"], rejected["id"])
    repaired = publish(
        (restarted, body, clock),
        tree_sha="7" * 40,
        check_tree_sha="7" * 40,
        producer_epoch=2,
    )
    lineage = restarted.view(body["run_id"])["repair_lineage"][
        body["tasks"][0]["task_id"]
    ]
    assert lineage["ticket_id"] == rejected["id"]
    assert lineage["repair_candidate"] == {
        "tree_sha": repaired["metadata"]["tree_sha"],
        "producer_epoch": 2,
    }
    assert repaired["state"] == "pending"
    assert repaired["execution_allowed"] is False


@pytest.mark.parametrize(
    "uri_filename,query",
    [
        (True, "vfs=memdb&uri=true"),
        (True, "%76fs=memdb&uri=true"),
        (True, "vfs=memdb&u%72i=true"),
        (True, "%76%66%73=memdb&%75%72%69=true"),
        (True, ""),
        (False, "check_same_thread=false"),
        (False, "uri=false"),
    ],
)
def test_offline_store_refuses_uri_and_query_customization_before_open(
    tmp_path: Path, monkeypatch: Any, uri_filename: bool, query: str
) -> None:
    path = tmp_path / "synthetic-only.db"
    filename = path.as_uri() if uri_filename else str(path)
    url = "sqlite+pysqlite:///" + filename + ("?" + query if query else "")

    def forbidden_engine(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("A customized SQLite URL must be refused before opening a store")

    monkeypatch.setattr("adf_api.human_review.create_engine", forbidden_engine)
    with pytest.raises(DomainError) as error:
        HumanReviewLedger(url, now=lambda: NOW)
    assert error.value.code == "OFFLINE_STORE_REQUIRED"
    assert not path.exists()
