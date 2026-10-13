"""Opaque M1 consent ledger; no native delivery or commit authority is issued."""

from typing import Any
from uuid import NAMESPACE_URL, uuid5

from fastapi import APIRouter
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.orm import Session

from .db import Database
from .definitions import get, identifier
from .errors import DomainError
from .evidence import target_evidence
from .ledger import RUN_TERMINAL, approval_bindings, clock, instant, lock_run
from .models import Audit, Execution, ReviewCapsule, Run, SourceDisclosureGrant
from .privacy import digest
from .schemas import CapsuleGrantInput, CapsuleMetadata, CapsuleRevokeInput
from .source_boundary import blocked, source_mode


def binding(session: Session, run: Run, target: Execution) -> str:
    checks = list(
        session.scalars(
            select(Execution)
            .where(
                Execution.run_id == run.id,
                Execution.operation == "test",
                Execution.status == "succeeded",
            )
            .order_by(Execution.id)
        )
    )
    return digest(
        {
            "run": approval_bindings(run),
            "project": run.snapshot["project"],
            "task_snapshots": run.snapshot["task_snapshots"],
            "agents_by_role": run.snapshot["agents_by_role"],
            "target": {
                "id": target.id,
                "revision": target.revision,
                "request_hash": target.request_hash,
                "result": target.result,
            },
            "checks": [
                {"id": row.id, "revision": row.revision, "result": row.result}
                for row in checks
                if row.request.get("target_execution_id") == target.id
            ],
        }
    )


def register_capsule(
    session: Session, run: Run, execution: Execution, payload: dict[str, Any]
) -> None:
    metadata = CapsuleMetadata.model_validate(payload.get("capsule")).model_dump()
    target = get(
        session, Execution, identifier(execution.request["target_execution_id"])
    )
    target_evidence(session, run, execution.request, "prepare_review")
    expected = {
        "capsule_id": str(uuid5(NAMESPACE_URL, execution.id + ":source-capsule-v1")),
        "project_id": run.project_id,
        "run_id": run.id,
        "target_execution_id": target.id,
        "root_base_sha": run.snapshot["root_base_sha"],
        "tree_sha": target.result.get("tree_sha"),
        "base_tree_sha": target.result.get("base_tree_sha"),
        "reviewer_id": execution.request["agent"]["id"],
        "reviewer_config_id": execution.request["agent_config_version"],
        "developer_id": target.request["agent"]["id"],
        "recipient": run.snapshot["review_recipient"],
        "recipient_sha256": digest(run.snapshot["review_recipient"]),
    }
    if (
        run.snapshot.get("review_protocol") != "source-capsule-v1"
        or execution.request.get("review_protocol") != "source-capsule-v1"
        or any(metadata[key] != value for key, value in expected.items())
        or metadata["reviewer_id"] == metadata["developer_id"]
    ):
        raise DomainError(
            "SOURCE_CAPSULE_CHANGED",
            "Capsule metadata does not bind the fenced preparation.",
        )
    session.add(
        ReviewCapsule(
            id=metadata["capsule_id"],
            run_id=run.id,
            preparation_execution_id=execution.id,
            target_execution_id=target.id,
            data=metadata,
            snapshot_hash=digest(metadata),
            binding_hash=binding(session, run, target),
        )
    )
    session.flush()


def current(session: Session, run: Run, capsule: ReviewCapsule) -> bool:
    target = get(session, Execution, capsule.target_execution_id)
    preparation = get(session, Execution, capsule.preparation_execution_id)
    if (
        not source_mode(run)
        or target.status != "succeeded"
        or preparation.status != "succeeded"
        or target.request.get("review_protocol") != "source-capsule-v1"
    ):
        return False
    if (
        run.cancel_requested
        or run.status in RUN_TERMINAL
        or instant(run.snapshot["deadline_at"]) <= clock(session)
    ):
        return False
    if capsule.snapshot_hash != digest(capsule.data) or capsule.binding_hash != binding(
        session, run, target
    ):
        return False
    writers = session.scalars(
        select(Execution).where(
            Execution.run_id == run.id,
            Execution.operation == "agent_task",
            Execution.status == "succeeded",
        )
    )
    return not any(
        row.id != target.id
        and row.request.get("task_id") == target.request.get("task_id")
        and row.created_at >= target.created_at
        and row.result.get("tree_sha") != target.result.get("tree_sha")
        for row in writers
    )


def retire(
    session: Session, capsule: ReviewCapsule, grant: SourceDisclosureGrant | None
) -> None:
    if grant is not None and grant.invalidated_at is None:
        grant.invalidated_at, grant.revision = (
            clock(session).isoformat(),
            grant.revision + 1,
        )
        session.add(
            Audit(
                actor="ledger",
                action="source.invalidated",
                resource_id=grant.id,
                payload={
                    "capsule_id": capsule.id,
                    "snapshot_hash": grant.snapshot_hash,
                },
            )
        )


def capsule_view(session: Session, run: Run, capsule: ReviewCapsule) -> dict[str, Any]:
    try:
        metadata = CapsuleMetadata.model_validate(capsule.data).model_dump()
    except ValidationError as exc:
        raise blocked() from exc
    grant = session.scalar(
        select(SourceDisclosureGrant).where(
            SourceDisclosureGrant.capsule_id == capsule.id
        )
    )
    valid = current(session, run, capsule)
    if not valid:
        retire(session, capsule, grant)
    state = "invalidated" if not valid else "active"
    projected = None
    if grant is not None:
        if grant.revoked_at:
            state = "revoked"
        elif grant.invalidated_at:
            state = "invalidated"
        elif instant(grant.expires_at) <= clock(session):
            state = "expired"
        try:
            decision = CapsuleGrantInput.model_validate(
                grant.snapshot["decision"]
            ).model_dump()
        except (ValidationError, KeyError) as exc:
            raise blocked() from exc
        if (
            grant.snapshot_hash != digest(grant.snapshot)
            or grant.snapshot.get("metadata") != capsule.data
        ):
            state = "invalidated"
        projected = {
            "id": grant.id,
            "revision": grant.revision,
            "state": state,
            "expires_at": grant.expires_at,
            "max_attempts": decision["max_attempts"],
            "purpose": decision["purpose"],
            "retention": decision["retention"],
            "snapshot_hash": grant.snapshot_hash,
        }
    return {
        "id": capsule.id,
        "revision": capsule.revision,
        "metadata": metadata,
        "snapshot_hash": capsule.snapshot_hash,
        "grant": projected,
    }


def list_capsules(session: Session, run: Run) -> dict[str, Any]:
    return {
        "items": [
            capsule_view(session, run, row)
            for row in session.scalars(
                select(ReviewCapsule)
                .where(ReviewCapsule.run_id == run.id)
                .order_by(ReviewCapsule.created_at)
            )
        ],
        "next_cursor": None,
    }


def build_router(database: Database) -> APIRouter:
    router = APIRouter()

    @router.get("/api/runs/{run_id}/review-capsules")
    @router.get("/internal/runs/{run_id}/review-capsules")
    def capsules(run_id: str) -> dict[str, Any]:
        with database.transaction() as session:
            return list_capsules(session, lock_run(session, run_id))

    @router.post("/api/review-capsules/{capsule_id}/grant")
    def grant(capsule_id: str, body: CapsuleGrantInput) -> dict[str, Any]:
        with database.transaction() as session:
            capsule = get(session, ReviewCapsule, identifier(capsule_id))
            run = lock_run(session, capsule.run_id)
            capsule = get(session, ReviewCapsule, capsule.id, lock=True)
            if body.revision != capsule.revision:
                raise DomainError("VERSION_CONFLICT", "Capsule revision changed.")
            if (
                body.capsule_sha256 != capsule.data["capsule_sha256"]
                or body.inspected_sha256 != body.capsule_sha256
            ):
                raise DomainError(
                    "CAPSULE_DIGEST_MISMATCH",
                    "Consent requires the exact inspected capsule digest.",
                )
            if not current(session, run, capsule):
                previous = session.scalar(
                    select(SourceDisclosureGrant).where(
                        SourceDisclosureGrant.capsule_id == capsule.id
                    )
                )
                retire(session, capsule, previous)
                raise DomainError(
                    "SNAPSHOT_STALE",
                    "Capsule lifecycle or exact evidence changed.",
                    persist=True,
                )
            expiry = instant(body.expires_at)
            if expiry <= clock(session) or expiry > instant(
                run.snapshot["deadline_at"]
            ):
                raise DomainError(
                    "GRANT_EXPIRED",
                    "Grant expiry must be future and within the run deadline.",
                )
            decision = body.model_dump()
            decision["expires_at"] = expiry.isoformat()
            snapshot = {
                "metadata": capsule.data,
                "capsule_revision": capsule.revision,
                "decision": decision,
            }
            previous = session.scalar(
                select(SourceDisclosureGrant).where(
                    SourceDisclosureGrant.capsule_id == capsule.id
                )
            )
            if previous:
                state = capsule_view(session, run, capsule)["grant"]["state"]
                if state != "active":
                    raise DomainError(
                        "GRANT_" + state.upper(),
                        "Retired consent cannot be reactivated.",
                    )
                if previous.snapshot != snapshot:
                    raise DomainError(
                        "IDEMPOTENCY_CONFLICT", "A capsule grant is immutable."
                    )
            else:
                previous = SourceDisclosureGrant(
                    capsule_id=capsule.id,
                    snapshot=snapshot,
                    snapshot_hash=digest(snapshot),
                    expires_at=expiry.isoformat(),
                )
                session.add(previous)
                session.flush()
                session.add(
                    Audit(
                        actor="admin",
                        action="source.granted",
                        resource_id=previous.id,
                        payload={
                            "capsule_id": capsule.id,
                            "snapshot_hash": previous.snapshot_hash,
                        },
                    )
                )
            return capsule_view(session, run, capsule)

    @router.post("/api/review-capsules/{capsule_id}/revoke")
    def revoke(capsule_id: str, body: CapsuleRevokeInput) -> dict[str, Any]:
        with database.transaction() as session:
            capsule = get(session, ReviewCapsule, identifier(capsule_id))
            run = lock_run(session, capsule.run_id)
            capsule = get(session, ReviewCapsule, capsule.id, lock=True)
            row = session.scalar(
                select(SourceDisclosureGrant)
                .where(SourceDisclosureGrant.capsule_id == capsule.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if row is None:
                raise DomainError(
                    "GRANT_REQUIRED", "No consent exists for this capsule."
                )
            if row.revision != body.revision:
                raise DomainError("VERSION_CONFLICT", "Grant revision changed.")
            if row.revoked_at is None:
                row.revoked_at, row.revision = (
                    clock(session).isoformat(),
                    row.revision + 1,
                )
                session.add(
                    Audit(
                        actor="admin",
                        action="source.revoked",
                        resource_id=row.id,
                        payload={
                            "capsule_id": capsule.id,
                            "snapshot_hash": row.snapshot_hash,
                        },
                    )
                )
            return capsule_view(session, run, capsule)

    return router
