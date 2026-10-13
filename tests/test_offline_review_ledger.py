"""Actual isolated PostgreSQL CAS, never native delivery or production consent."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select, text, update
from sqlalchemy.orm import Session

from adf_api.errors import DomainError
from adf_api.offline_review_ledger import Attempt, OfflineReviewLedger, Scope

pytestmark = pytest.mark.skipif(
    not os.getenv("ADF_OFFLINE_TEST_DATABASE_URL"),
    reason="Dedicated offline PostgreSQL required",
)


@pytest.fixture
def ledger() -> Any:
    engine = create_engine(os.environ["ADF_OFFLINE_TEST_DATABASE_URL"])
    value = OfflineReviewLedger(engine)
    value.initialize()
    yield value
    engine.dispose()


def scope() -> Scope:
    return Scope(
        case_id=str(uuid4()),
        project_id=str(uuid4()),
        run_id=str(uuid4()),
        target_execution_id=str(uuid4()),
        reviewer_execution_id=str(uuid4()),
        capsule_id=str(uuid4()),
        reviewer_id=str(uuid4()),
        developer_id=str(uuid4()),
        generation=str(uuid4()),
        lease_epoch=1,
        capsule_sha256="a" * 64,
        requirements_sha256="b" * 64,
        recipient_sha256="c" * 64,
        check_sha256="d" * 64,
        request_sha256="e" * 64,
        policy_sha256="9" * 64,
        commit_allowed=True,
        base_tree_sha="1" * 40,
        tree_sha="2" * 40,
        check_tree_sha="2" * 40,
        required_versions=[
            {"file_id": str(uuid4()), "side": "after", "sha256": "f" * 64, "bytes": 11}
        ],
        criterion_ids=[str(uuid4())],
        serialized_bytes=1024,
        retention_seconds=60,
        expires_at=datetime.now(UTC) + timedelta(minutes=3),
        deadline_at=datetime.now(UTC) + timedelta(minutes=5),
    )


def attempt(value: Scope, **changes: Any) -> Attempt:
    return Attempt(
        case_id=value.case_id,
        action_id=str(uuid4()),
        kind="delivery",
        control_revision=1,
        grant_revision=1,
        scope_sha256=value.digest(),
        capsule_sha256=value.capsule_sha256,
        **changes,
    )


def test_delivery_cutoff_is_durable_idempotent_and_has_no_effect_authority(
    ledger: OfflineReviewLedger,
) -> None:
    value = scope()
    ledger.register(value)
    request = attempt(value)
    first = ledger.acquire(request)
    assert first == ledger.acquire(request)
    assert first["effect_authorized"] is False
    assert first["delivery_complete"] is False
    assert first["mode"] == "offline-simulation"
    assert OfflineReviewLedger(ledger.engine).acquire(request) == first


def test_distinct_concurrent_actions_cannot_consume_more_than_one_slot(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import actions

    value = scope()
    ledger.register(value)
    barrier = Barrier(8)

    def contender(_: int) -> str:
        barrier.wait(timeout=10)
        try:
            ledger.acquire(attempt(value))
            return "intent"
        except DomainError as exc:
            return exc.code

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(contender, range(8)))
    assert results.count("intent") == 1
    assert results.count("ATTEMPT_CONSUMED") == 7
    with Session(ledger.engine) as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(actions)
                .where(actions.c.case_id == value.case_id)
            )
            == 1
        )


def test_identical_concurrent_retry_returns_same_immutable_action(
    ledger: OfflineReviewLedger,
) -> None:
    value = scope()
    ledger.register(value)
    request = attempt(value)
    barrier = Barrier(6)

    def contender(_: int) -> dict[str, Any]:
        barrier.wait(timeout=10)
        return ledger.acquire(request)

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(contender, range(6)))
    assert all(result == results[0] for result in results)


@pytest.mark.parametrize(
    "field,value",
    [
        ("scope_sha256", "1" * 64),
        ("capsule_sha256", "1" * 64),
        ("control_revision", 2),
        ("grant_revision", 2),
    ],
)
def test_changed_digest_or_revision_cannot_acquire(
    ledger: OfflineReviewLedger, field: str, value: Any
) -> None:
    original = scope()
    ledger.register(original)
    data = attempt(original).model_dump()
    data[field] = value
    with pytest.raises(DomainError) as error:
        ledger.acquire(Attempt.model_validate(data))
    assert error.value.code in {"VERSION_CONFLICT", "OFFLINE_DIGEST_MISMATCH"}


def test_same_action_id_with_changed_bytes_conflicts(
    ledger: OfflineReviewLedger,
) -> None:
    value = scope()
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    data = {**request.model_dump(), "capsule_sha256": "1" * 64}
    with pytest.raises(DomainError, match="refused") as error:
        ledger.acquire(Attempt.model_validate(data))
    assert error.value.code == "IDEMPOTENCY_CONFLICT"


def test_revocation_after_cutoff_preserves_consumed_action_but_fences_commit(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Control

    value = scope()
    ledger.register(value)
    request = attempt(value)
    old = ledger.acquire(request)
    state = ledger.control(
        Control(case_id=value.case_id, control_revision=1, decision="revoke")
    )
    assert state["state"] == "revoked"
    assert ledger.acquire(request) == old
    request2 = Attempt.model_validate(
        {
            **attempt(value).model_dump(),
            "control_revision": 2,
            "grant_revision": 2,
            "kind": "commit",
        }
    )
    with pytest.raises(DomainError) as error:
        ledger.acquire(request2)
    assert error.value.code == "OFFLINE_REVOKED"


def test_expired_scope_is_not_consumed(ledger: OfflineReviewLedger) -> None:
    from adf_api.offline_review_ledger import actions

    data = scope().model_dump()
    data["expires_at"] = datetime.now(UTC) - timedelta(seconds=1)
    value = Scope.model_validate(data)
    ledger.register(value)
    with pytest.raises(DomainError) as error:
        ledger.acquire(attempt(value))
    assert error.value.code == "GRANT_EXPIRED"
    with Session(ledger.engine) as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(actions)
                .where(actions.c.case_id == value.case_id)
            )
            == 0
        )


def test_receipt_digest_is_bound_and_not_an_effect_permit(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Receipt

    value = scope()
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    receipt = Receipt(
        case_id=value.case_id,
        action_id=request.action_id,
        scope_sha256=value.digest(),
        request_sha256=value.request_sha256,
        serialized_bytes=value.serialized_bytes,
        versions=value.required_versions,
        outcome="simulated_ack",
    )
    saved = ledger.record_receipt(receipt)
    assert saved == ledger.record_receipt(receipt)
    assert saved["simulation_complete"] is True
    assert saved["delivery_complete"] is False
    assert saved["effect_authorized"] is False
    data = {**receipt.model_dump(), "request_sha256": "1" * 64}
    with pytest.raises(DomainError) as error:
        ledger.record_receipt(Receipt.model_validate(data))
    assert error.value.code == "IDEMPOTENCY_CONFLICT"


def test_uncertain_receipt_survives_restart_without_refund(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Receipt

    value = scope()
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    receipt = Receipt(
        case_id=value.case_id,
        action_id=request.action_id,
        scope_sha256=value.digest(),
        request_sha256=value.request_sha256,
        serialized_bytes=value.serialized_bytes,
        versions=[],
        outcome="uncertain",
    )
    result = ledger.record_receipt(receipt)
    assert result["simulation_complete"] is False
    restarted = OfflineReviewLedger(ledger.engine)
    assert restarted.record_receipt(receipt) == result
    with pytest.raises(DomainError) as error:
        restarted.acquire(attempt(value))
    assert error.value.code == "ATTEMPT_CONSUMED"


def test_snapshot_tamper_is_refused(ledger: OfflineReviewLedger) -> None:
    from adf_api.offline_review_ledger import cases

    value = scope()
    ledger.register(value)
    with ledger.engine.begin() as connection:
        connection.execute(
            update(cases)
            .where(cases.c.id == value.case_id)
            .values(snapshot_sha256="0" * 64)
        )
    with pytest.raises(DomainError) as error:
        ledger.acquire(attempt(value))
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


def test_native_delivery_is_always_refused(ledger: OfflineReviewLedger) -> None:
    with pytest.raises(DomainError) as error:
        ledger.native_delivery()
    assert error.value.code == "REVIEW_CAPABILITY_UNVERIFIED"


def reviewed(
    ledger: OfflineReviewLedger, value: Scope | None = None
) -> tuple[Scope, dict[str, Any], dict[str, Any]]:
    from adf_api.offline_review_ledger import Judgment, Receipt

    value = scope() if value is None else value
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    receipt = ledger.record_receipt(
        Receipt(
            case_id=value.case_id,
            action_id=request.action_id,
            scope_sha256=value.digest(),
            request_sha256=value.request_sha256,
            serialized_bytes=value.serialized_bytes,
            versions=value.required_versions,
            outcome="simulated_ack",
        )
    )
    judgment = ledger.record_judgment(
        Judgment(
            case_id=value.case_id,
            action_id=request.action_id,
            receipt_sha256=receipt["receipt_sha256"],
            decision="approve",
            context_sufficient=True,
            criterion_ids=value.criterion_ids,
        )
    )
    return value, receipt, judgment


def commit_request(
    value: Scope, receipt: dict[str, Any], judgment: dict[str, Any]
) -> Attempt:
    return Attempt.model_validate(
        {
            **attempt(value).model_dump(),
            "kind": "commit",
            "receipt_sha256": receipt["receipt_sha256"],
            "judgment_sha256": judgment["judgment_sha256"],
        }
    )


def wait_for_database_lock(ledger: OfflineReviewLedger) -> None:
    import time

    limit = time.monotonic() + 5
    while time.monotonic() < limit:
        with ledger.engine.connect() as connection:
            waiting = connection.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'"
                )
            )
        if waiting:
            return
        time.sleep(0.01)
    pytest.fail("Independent PostgreSQL session never reached the row lock")


def test_commit_simulation_cutoff_is_one_shot_and_never_authorizes_git(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Control

    value, receipt, judgment = reviewed(ledger)
    request = commit_request(value, receipt, judgment)
    view = ledger.acquire(request)
    assert view["effect_authorized"] is False
    ledger.control(
        Control(case_id=value.case_id, control_revision=1, decision="cancel")
    )
    assert ledger.acquire(request) == view
    with pytest.raises(DomainError):
        ledger.acquire(commit_request(value, receipt, judgment))


def test_commit_simulation_rejects_changed_receipt_digest(
    ledger: OfflineReviewLedger,
) -> None:
    value, receipt, judgment = reviewed(ledger)
    request = commit_request(value, receipt, judgment)
    changed = Attempt.model_validate(
        {**request.model_dump(), "receipt_sha256": "0" * 64}
    )
    with pytest.raises(DomainError) as error:
        ledger.acquire(changed)
    assert error.value.code == "OFFLINE_REVIEW_REQUIRED"


@pytest.mark.parametrize("control", ["revoke", "cancel"])
def test_control_and_new_intent_have_one_serialization_cutoff(
    ledger: OfflineReviewLedger, control: str
) -> None:
    from adf_api.offline_review_ledger import actions, cases

    value = scope()
    ledger.register(value)
    # Hold the same row as control() in a separate physical PostgreSQL transaction.
    with Session(ledger.engine) as holder, holder.begin():
        holder.execute(
            select(cases).where(cases.c.id == value.case_id).with_for_update()
        ).one()
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(ledger.acquire, attempt(value))
            wait_for_database_lock(ledger)
            holder.execute(
                update(cases)
                .where(cases.c.id == value.case_id)
                .values(
                    state="revoked" if control == "revoke" else "cancelled",
                    control_revision=2,
                    grant_revision=2 if control == "revoke" else 1,
                )
            )
            holder.commit()
            with pytest.raises(DomainError) as error:
                pending.result(timeout=10)
            assert error.value.code == "VERSION_CONFLICT"
    with Session(ledger.engine) as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(actions)
                .where(actions.c.case_id == value.case_id)
            )
            == 0
        )


def test_expiry_is_checked_after_waiting_for_row_lock(
    ledger: OfflineReviewLedger,
) -> None:
    import time

    from adf_api.offline_review_ledger import cases

    data = scope().model_dump()
    data["expires_at"] = datetime.now(UTC) + timedelta(seconds=0.5)
    value = Scope.model_validate(data)
    ledger.register(value)
    with Session(ledger.engine) as holder, holder.begin():
        holder.execute(
            select(cases).where(cases.c.id == value.case_id).with_for_update()
        ).one()
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(ledger.acquire, attempt(value))
            wait_for_database_lock(ledger)
            time.sleep(0.8)
            holder.commit()
            with pytest.raises(DomainError) as error:
                pending.result(timeout=10)
            assert error.value.code == "GRANT_EXPIRED"


def test_incomplete_receipt_cannot_be_followed_by_simulated_approval(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Judgment, Receipt

    value = scope()
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    receipt = ledger.record_receipt(
        Receipt(
            case_id=value.case_id,
            action_id=request.action_id,
            scope_sha256=value.digest(),
            request_sha256=value.request_sha256,
            serialized_bytes=value.serialized_bytes,
            versions=[],
            outcome="simulated_ack",
        )
    )
    assert receipt["simulation_complete"] is False
    with pytest.raises(DomainError) as error:
        ledger.record_judgment(
            Judgment(
                case_id=value.case_id,
                action_id=request.action_id,
                receipt_sha256=receipt["receipt_sha256"],
                decision="approve",
                context_sufficient=True,
                criterion_ids=value.criterion_ids,
            )
        )
    assert error.value.code == "OFFLINE_REVIEW_REQUIRED"


def test_original_commit_policy_still_blocks_simulation_commit(
    ledger: OfflineReviewLedger,
) -> None:
    value = Scope.model_validate({**scope().model_dump(), "commit_allowed": False})
    value, receipt, judgment = reviewed(ledger, value)
    with pytest.raises(DomainError) as error:
        ledger.acquire(commit_request(value, receipt, judgment))
    assert error.value.code == "OFFLINE_REVIEW_REQUIRED"


def test_receipt_cannot_claim_another_request_digest(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Receipt

    value = scope()
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    with pytest.raises(DomainError) as error:
        ledger.record_receipt(
            Receipt(
                case_id=value.case_id,
                action_id=request.action_id,
                scope_sha256=value.digest(),
                request_sha256="0" * 64,
                serialized_bytes=value.serialized_bytes,
                versions=value.required_versions,
                outcome="simulated_ack",
            )
        )
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


@pytest.mark.parametrize("decision", ["reject", "needs_context"])
def test_non_approved_judgment_is_preserved_and_blocks_commit(
    ledger: OfflineReviewLedger, decision: str
) -> None:
    from adf_api.offline_review_ledger import Judgment, Receipt

    value = scope()
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    receipt = ledger.record_receipt(
        Receipt(
            case_id=value.case_id,
            action_id=request.action_id,
            scope_sha256=value.digest(),
            request_sha256=value.request_sha256,
            serialized_bytes=value.serialized_bytes,
            versions=value.required_versions,
            outcome="simulated_ack",
        )
    )
    body = Judgment(
        case_id=value.case_id,
        action_id=request.action_id,
        receipt_sha256=receipt["receipt_sha256"],
        decision=decision,
        context_sufficient=False,
        criterion_ids=[],
    )
    judgment = ledger.record_judgment(body)
    assert judgment == ledger.record_judgment(body)
    with pytest.raises(DomainError):
        ledger.acquire(commit_request(value, receipt, judgment))
    approved = Judgment.model_validate(
        {
            **body.model_dump(),
            "decision": "approve",
            "context_sufficient": True,
            "criterion_ids": value.criterion_ids,
        }
    )
    with pytest.raises(DomainError) as error:
        ledger.record_judgment(approved)
    assert error.value.code == "IDEMPOTENCY_CONFLICT"


def test_concurrent_registration_is_idempotent_without_reactivation(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Control

    value = scope()
    barrier = Barrier(6)

    def contender(_: int) -> None:
        barrier.wait(timeout=10)
        ledger.register(value)

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(contender, range(6)))
    ledger.control(
        Control(case_id=value.case_id, control_revision=1, decision="revoke")
    )
    ledger.register(value)
    with pytest.raises(DomainError):
        ledger.acquire(attempt(value))


def test_delivery_attempt_cannot_smuggle_commit_receipt_fields() -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Attempt.model_validate(
            {**attempt(scope()).model_dump(), "receipt_sha256": "1" * 64}
        )


@pytest.mark.parametrize("field", ["case_id", "kind"])
def test_action_replay_rejects_changed_relational_identity(
    ledger: OfflineReviewLedger, field: str
) -> None:
    from adf_api.offline_review_ledger import actions

    value = scope()
    ledger.register(value)
    request = attempt(value)
    ledger.acquire(request)
    other = Scope.model_validate({**value.model_dump(), "case_id": str(uuid4())})
    ledger.register(other)
    with ledger.engine.begin() as connection:
        connection.execute(
            update(actions)
            .where(actions.c.id == request.action_id)
            .values({field: other.case_id if field == "case_id" else "commit"})
        )
    with pytest.raises(DomainError) as error:
        ledger.acquire(request)
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


def rewrite_stored_body(
    ledger: OfflineReviewLedger, table: Any, identity: str, field: str, value: Any
) -> str:
    from adf_api.privacy import digest

    with ledger.engine.begin() as connection:
        body = dict(
            connection.scalar(select(table.c.request).where(table.c.id == identity))
        )
        body[field] = value
        checksum = digest(body)
        connection.execute(
            update(table)
            .where(table.c.id == identity)
            .values(request=body, request_sha256=checksum)
        )
    return checksum


def delivery_receipt(
    ledger: OfflineReviewLedger,
) -> tuple[Scope, dict[str, Any]]:
    from adf_api.offline_review_ledger import Receipt

    current = scope()
    ledger.register(current)
    request = attempt(current)
    ledger.acquire(request)
    receipt = ledger.record_receipt(
        Receipt(
            case_id=current.case_id,
            action_id=request.action_id,
            scope_sha256=current.digest(),
            request_sha256=current.request_sha256,
            serialized_bytes=current.serialized_bytes,
            versions=current.required_versions,
            outcome="simulated_ack",
        )
    )
    return current, receipt


@pytest.mark.parametrize(
    "field,value",
    [
        ("case_id", str(uuid4())),
        ("action_id", str(uuid4())),
        ("kind", "commit"),
        ("scope_sha256", "0" * 64),
        ("capsule_sha256", "0" * 64),
        ("unexpected", True),
    ],
)
def test_receipt_rejects_rehashed_action_body_outside_its_scope(
    ledger: OfflineReviewLedger, field: str, value: Any
) -> None:
    from adf_api.offline_review_ledger import Receipt, actions

    current = scope()
    ledger.register(current)
    request = attempt(current)
    ledger.acquire(request)
    rewrite_stored_body(ledger, actions, request.action_id, field, value)
    with pytest.raises(DomainError) as error:
        ledger.record_receipt(
            Receipt(
                case_id=current.case_id,
                action_id=request.action_id,
                scope_sha256=current.digest(),
                request_sha256=current.request_sha256,
                serialized_bytes=current.serialized_bytes,
                versions=current.required_versions,
                outcome="simulated_ack",
            )
        )
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


@pytest.mark.parametrize(
    "field,value",
    [
        ("case_id", str(uuid4())),
        ("action_id", str(uuid4())),
        ("scope_sha256", "0" * 64),
        ("request_sha256", "0" * 64),
        ("serialized_bytes", 1025),
    ],
)
def test_judgment_rejects_rehashed_receipt_body_outside_its_scope(
    ledger: OfflineReviewLedger, field: str, value: Any
) -> None:
    from adf_api.offline_review_ledger import Judgment, receipts

    current, receipt = delivery_receipt(ledger)
    checksum = rewrite_stored_body(
        ledger, receipts, receipt["receipt_id"], field, value
    )
    with pytest.raises(DomainError) as error:
        ledger.record_judgment(
            Judgment(
                case_id=current.case_id,
                action_id=receipt["action_id"],
                receipt_sha256=checksum,
                decision="approve",
                context_sufficient=True,
                criterion_ids=current.criterion_ids,
            )
        )
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


@pytest.mark.parametrize("field", ["case_id", "action_id"])
def test_commit_rejects_rehashed_judgment_body_outside_its_scope(
    ledger: OfflineReviewLedger, field: str
) -> None:
    from adf_api.offline_review_ledger import judgments

    current, receipt, judgment = reviewed(ledger)
    checksum = rewrite_stored_body(
        ledger, judgments, judgment["judgment_id"], field, str(uuid4())
    )
    with pytest.raises(DomainError) as error:
        ledger.acquire(commit_request(current, receipt, {"judgment_sha256": checksum}))
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


@pytest.mark.parametrize("record", ["receipt", "judgment"])
def test_commit_rejects_changed_evidence_row_identity(
    ledger: OfflineReviewLedger, record: str
) -> None:
    from adf_api.offline_review_ledger import judgments, receipts

    current, receipt, judgment = reviewed(ledger)
    table = receipts if record == "receipt" else judgments
    identity = receipt["receipt_id"] if record == "receipt" else judgment["judgment_id"]
    with ledger.engine.begin() as connection:
        connection.execute(
            update(table).where(table.c.id == identity).values(id=str(uuid4()))
        )
    with pytest.raises(DomainError) as error:
        ledger.acquire(commit_request(current, receipt, judgment))
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


def test_reassigned_delivery_cannot_supply_foreign_commit_evidence(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import actions

    origin, receipt, judgment = reviewed(ledger)
    destination = Scope.model_validate({**origin.model_dump(), "case_id": str(uuid4())})
    ledger.register(destination)
    with ledger.engine.begin() as connection:
        connection.execute(
            update(actions)
            .where(actions.c.id == receipt["action_id"])
            .values(case_id=destination.case_id)
        )
    with pytest.raises(DomainError) as error:
        ledger.acquire(commit_request(destination, receipt, judgment))
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


def test_reassigned_receipt_cannot_supply_foreign_judgment(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import Judgment, receipts

    origin, receipt, _ = reviewed(ledger)
    destination = Scope.model_validate({**origin.model_dump(), "case_id": str(uuid4())})
    ledger.register(destination)
    request = attempt(destination)
    ledger.acquire(request)
    with ledger.engine.begin() as connection:
        connection.execute(
            update(receipts)
            .where(receipts.c.id == receipt["receipt_id"])
            .values(action_id=request.action_id)
        )
    with pytest.raises(DomainError) as error:
        ledger.record_judgment(
            Judgment(
                case_id=destination.case_id,
                action_id=request.action_id,
                receipt_sha256=receipt["receipt_sha256"],
                decision="approve",
                context_sufficient=True,
                criterion_ids=destination.criterion_ids,
            )
        )
    assert error.value.code == "OFFLINE_DIGEST_MISMATCH"


def test_same_global_action_id_race_across_cases_returns_domain_conflict(
    ledger: OfflineReviewLedger,
) -> None:
    from adf_api.offline_review_ledger import actions

    first = scope()
    second = Scope.model_validate({**first.model_dump(), "case_id": str(uuid4())})
    ledger.register(first)
    ledger.register(second)
    requests = [attempt(first), attempt(second)]
    requests[1] = Attempt.model_validate(
        {**requests[1].model_dump(), "action_id": requests[0].action_id}
    )
    barrier = Barrier(2)
    backend_ids: list[int] = []

    def before_insert(
        connection: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if (
            context.compiled is not None
            and context.isinsert
            and getattr(context.compiled.statement, "table", None) is actions
        ):
            backend_ids.append(connection.scalar(select(func.pg_backend_pid())))
            barrier.wait(timeout=10)

    def contender(request: Attempt) -> tuple[str, str]:
        try:
            ledger.acquire(request)
            return request.case_id, "intent"
        except DomainError as exc:
            return request.case_id, exc.code

    event.listen(ledger.engine, "before_cursor_execute", before_insert)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = [pool.submit(contender, request) for request in requests]
            results = [future.result(timeout=15) for future in pending]
    finally:
        event.remove(ledger.engine, "before_cursor_execute", before_insert)
    assert len(set(backend_ids)) == 2
    assert sorted(result for _, result in results) == ["IDEMPOTENCY_CONFLICT", "intent"]
    winner = next(case_id for case_id, result in results if result == "intent")
    loser = first if winner == second.case_id else second
    with Session(ledger.engine) as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(actions)
                .where(actions.c.id == requests[0].action_id)
            )
            == 1
        )
    retry = requests[0] if winner == first.case_id else requests[1]
    assert ledger.acquire(retry)["case_id"] == winner
    assert ledger.acquire(attempt(loser))["case_id"] == loser.case_id
