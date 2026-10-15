"""PostgreSQL human authority and transactional dispatch outbox; no native grant."""

from __future__ import annotations

import copy
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast
from uuid import NAMESPACE_URL, uuid5

from fastapi import APIRouter, Request
from pydantic import Field
from sqlalchemy import Table, select
from sqlalchemy.engine import Connection

from .db import Database
from .human_review import PROTOCOL, Closed, HumanReviewLedger, Identity, Positive, fail
from .models import HumanDispatch, HumanPilot
from .privacy import digest

_PILOTS = cast(Table, HumanPilot.__table__)
_DISPATCHES = cast(Table, HumanDispatch.__table__)


class DispatchInput(Closed):
    operation: Literal[
        "prepare-task", "prepare-integration", "commit-ticket", "reconcile-intent"
    ]
    subject_id: Identity


class DispatchOwner(Closed):
    worker_id: Identity


class DispatchFence(DispatchOwner):
    epoch: Positive


class DispatchResult(Closed):
    status: Literal["completed", "blocked", "uncertain"]
    ticket_id: Identity | None = None
    intent_id: Identity | None = None
    code: (
        Literal[
            "CAPABILITY_UNSUPPORTED",
            "CHECK_FAILED",
            "CANCELLED",
            "HUMAN_RUN_BLOCKED",
            "HUMAN_EVIDENCE_CHANGED",
            "EXECUTION_UNCERTAIN",
        ]
        | None
    ) = None


class DispatchFinish(DispatchFence):
    result: DispatchResult


class Delivered(Closed):
    stream_id: str = Field(pattern=r"^[0-9]{1,20}-[0-9]{1,20}$")


class PostgresHumanAuthority(HumanReviewLedger):
    """Real migrated PG tables; constructor neither opens a store nor issues DDL.

    The protocol remains synthetic-only until separate operational admission.
    SQLite constructors and legacy/native execution admission remain unchanged.
    """

    def __init__(
        self, database: Database, *, now: Callable[[], datetime] | None = None
    ) -> None:
        if database.engine.dialect.name != "postgresql":
            raise ValueError("HUMAN_POSTGRES_REQUIRED")
        self.engine = database.engine
        self._table = _PILOTS
        self.now = now or (lambda: datetime.now(UTC))

    def _hold_slot(self, db: Connection, state: dict[str, Any]) -> bool:
        return (
            super()._hold_slot(db, state)
            or db.scalar(
                select(HumanDispatch.id)
                .where(
                    HumanDispatch.run_id == state["spec"]["run_id"],
                    HumanDispatch.status.in_(("claimed", "uncertain")),
                )
                .limit(1)
            )
            is not None
        )

    def active(self) -> dict[str, Any]:
        with self.engine.connect() as db:
            ids = (
                db.execute(
                    select(self._table.c.id)
                    .where(self._table.c.active_slot.is_not(None))
                    .limit(2)
                )
                .scalars()
                .all()
            )
        return {"items": [self.view(identity) for identity in ids]}

    @staticmethod
    def _job(db: Connection, identity: str) -> dict[str, Any]:
        table = _DISPATCHES
        row = (
            db.execute(select(table).where(table.c.id == identity).with_for_update())
            .mappings()
            .first()
        )
        if row is None:
            raise fail("HUMAN_DISPATCH_MISSING")
        return copy.deepcopy(dict(row))

    def _locked_job(
        self, db: Connection, identity: str
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        # Always pilot before dispatch: no opposite lock ordering across routes.
        run_id = db.scalar(
            select(HumanDispatch.run_id).where(HumanDispatch.id == identity)
        )
        if run_id is None:
            raise fail("HUMAN_DISPATCH_MISSING")
        state, _revision = self._load(db, run_id)
        return state, self._job(db, identity)

    @staticmethod
    def _put_job(db: Connection, job: dict[str, Any]) -> None:
        table = _DISPATCHES
        db.execute(table.update().where(table.c.id == job["id"]).values(**job))

    def dispatch(self, identity: str) -> dict[str, Any]:
        with self.engine.begin() as db:
            _state, job = self._locked_job(db, identity)
            return job

    def jobs(self, run_id: str) -> dict[str, Any]:
        with self.engine.begin() as db:
            self._load(db, run_id)
            rows = (
                db.execute(
                    select(HumanDispatch.__table__)
                    .where(HumanDispatch.run_id == run_id)
                    .order_by(HumanDispatch.created_at, HumanDispatch.id)
                    .limit(32)
                )
                .mappings()
                .all()
            )
            return {"items": [dict(row) for row in rows]}

    def enqueue(self, run_id: str, command: DispatchInput) -> dict[str, Any]:
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            self._refresh(state)
            operation, subject = command.operation, command.subject_id
            key = digest(
                {
                    "command": command.model_dump(),
                    "authority_revision": state["authority_revision"],
                }
            )
            identity = str(uuid5(NAMESPACE_URL, run_id + ":human-dispatch:" + key))
            prior = (
                db.execute(
                    select(HumanDispatch.__table__).where(HumanDispatch.id == identity)
                )
                .mappings()
                .first()
            )
            if prior:
                return dict(prior)
            if operation == "reconcile-intent":
                if not any(
                    row["id"] == subject and row["state"] != "published"
                    for row in state["intents"]
                ):
                    raise fail("HUMAN_DISPATCH_REFUSED")
            else:
                self._running(state)
                self._settled(state)
                if operation == "prepare-task":
                    if (
                        subject
                        not in {task["task_id"] for task in state["spec"]["tasks"]}
                        or subject in state["current"]
                        or subject in state["accepted"]
                    ):
                        raise fail("HUMAN_DISPATCH_REFUSED")
                elif operation == "prepare-integration":
                    if (
                        subject != run_id
                        or set(state["accepted"])
                        != {task["task_id"] for task in state["spec"]["tasks"]}
                        or "integration" in state["current"]
                    ):
                        raise fail("HUMAN_DISPATCH_REFUSED")
                elif operation == "commit-ticket":
                    self._ticket(state, subject, approved=True)
            count = len(
                db.execute(
                    select(HumanDispatch.id).where(HumanDispatch.run_id == run_id)
                ).all()
            )
            if count >= 32:
                raise fail("QUOTA_EXCEEDED")
            table = _DISPATCHES
            db.execute(
                table.insert().values(
                    id=identity,
                    revision=1,
                    created_at=self._time().isoformat(),
                    run_id=run_id,
                    operation=operation,
                    subject_id=subject,
                    command_hash=key,
                    authority_revision=state["authority_revision"],
                    status="pending",
                    epoch=0,
                    worker_id=None,
                    lease_until=None,
                    stream_id=None,
                    result=None,
                )
            )
            self._save(db, state, revision)
            return self._job(db, identity)

    def outbox(self) -> dict[str, Any]:
        with self.engine.connect() as db:
            rows = (
                db.execute(
                    select(HumanDispatch.id, HumanDispatch.run_id)
                    .where(
                        HumanDispatch.stream_id.is_(None),
                        HumanDispatch.status == "pending",
                    )
                    .order_by(HumanDispatch.created_at, HumanDispatch.id)
                    .limit(100)
                )
                .mappings()
                .all()
            )
            return {
                "items": [
                    {"id": row["id"], "run_id": row["run_id"], "protocol": PROTOCOL}
                    for row in rows
                ]
            }

    def delivered(self, identity: str, stream_id: str) -> dict[str, Any]:
        Delivered(stream_id=stream_id)
        with self.engine.begin() as db:
            _state, job = self._locked_job(db, identity)
            if job["stream_id"] is None:
                job["stream_id"] = stream_id
                self._put_job(db, job)
            return {"delivered": True}

    def claim(self, identity: str, worker_id: str) -> dict[str, Any]:
        DispatchOwner(worker_id=worker_id)
        with self.engine.begin() as db:
            state, job = self._locked_job(db, identity)
            if job["status"] in {"completed", "blocked", "cancelled"}:
                return {**job, "replayed": True}
            if job["status"] != "pending":
                if job["worker_id"] != worker_id:
                    raise fail("EXECUTION_UNCERTAIN")
                if datetime.fromisoformat(job["lease_until"]) <= self._time():
                    job["status"] = "uncertain"
                    self._put_job(db, job)
                return {**job, "replayed": True}
            if job["operation"] != "reconcile-intent" and (
                state["status"] != "running"
                or state["authority_revision"] != job["authority_revision"]
                or datetime.fromisoformat(state["spec"]["deadline_at"]) <= self._time()
            ):
                job.update(
                    status="cancelled",
                    result={
                        "status": "blocked",
                        "code": "CANCELLED",
                        "ticket_id": None,
                        "intent_id": None,
                    },
                )
                self._put_job(db, job)
                return {**job, "replayed": True}
            job.update(
                status="claimed",
                worker_id=worker_id,
                epoch=1,
                lease_until=(
                    self._time() + timedelta(seconds=45)
                    if job["operation"] == "reconcile-intent"
                    else min(
                        self._time() + timedelta(seconds=45),
                        datetime.fromisoformat(state["spec"]["deadline_at"]),
                    )
                ).isoformat(),
            )
            self._put_job(db, job)
            return {**job, "replayed": False}

    def guard_dispatch(self, identity: str, worker_id: str, epoch: int) -> None:
        with self.engine.begin() as db:
            state, job = self._locked_job(db, identity)
            if (
                job["status"] != "claimed"
                or job["worker_id"] != worker_id
                or job["epoch"] != epoch
                or datetime.fromisoformat(job["lease_until"]) <= self._time()
            ):
                raise fail("EXECUTION_UNCERTAIN")
            if job["operation"] != "reconcile-intent":
                self._running(state)
                if job["authority_revision"] != state["authority_revision"]:
                    raise fail("HUMAN_EVIDENCE_CHANGED")

    def finish(
        self, identity: str, worker_id: str, epoch: int, result: DispatchResult
    ) -> dict[str, Any]:
        with self.engine.begin() as db:
            state, job = self._locked_job(db, identity)
            body = result.model_dump()
            if job["worker_id"] != worker_id or job["epoch"] != epoch:
                raise fail("EXECUTION_UNCERTAIN")
            if job["status"] in {"completed", "blocked"}:
                if job["result"] != body:
                    raise fail("IDEMPOTENCY_CONFLICT")
                return job
            if result.status == "completed":
                if result.code is not None:
                    raise fail("HUMAN_DISPATCH_REFUSED")
                if job["operation"] in {"prepare-task", "prepare-integration"}:
                    # Settlement proves a persisted preparation, not present approval.
                    ticket = next(
                        (
                            item
                            for item in state["tickets"]
                            if item["id"] == result.ticket_id
                        ),
                        None,
                    )
                    publication = state["commands"].get(job["id"] + ":preview")
                    expected = (
                        job["subject_id"]
                        if job["operation"] == "prepare-task"
                        else "integration"
                    )
                    if (
                        ticket is None
                        or ticket["metadata"]["run_id"] != job["run_id"]
                        or self._key(ticket["metadata"]) != expected
                        or ticket["authority_revision"] != job["authority_revision"]
                        or ticket["metadata_sha256"] != digest(ticket["metadata"])
                        or ticket["binding_sha256"]
                        != digest(
                            {
                                "spec": state["spec"],
                                "authority_revision": job["authority_revision"],
                                "metadata": ticket["metadata"],
                            }
                        )
                        or publication
                        != {
                            "id": ticket["id"],
                            "hash": digest({"publish": ticket["metadata"]}),
                        }
                        or result.intent_id is not None
                    ):
                        raise fail("HUMAN_DISPATCH_REFUSED")
                else:
                    intent = next(
                        (
                            item
                            for item in state["intents"]
                            if item["id"] == result.intent_id
                            and item["state"] == "published"
                        ),
                        None,
                    )
                    if (
                        intent is None
                        or result.ticket_id is not None
                        or intent[
                            "ticket_id" if job["operation"] == "commit-ticket" else "id"
                        ]
                        != job["subject_id"]
                    ):
                        raise fail("HUMAN_DISPATCH_REFUSED")
            elif result.status == "blocked":
                if (
                    result.code is None
                    or result.ticket_id is not None
                    or result.intent_id is not None
                ):
                    raise fail("HUMAN_DISPATCH_REFUSED")
                if job["status"] == "uncertain" or any(
                    item["state"] != "published" for item in state["intents"]
                ):
                    body["status"] = "uncertain"
            job.update(status=body["status"], result=body)
            self._put_job(db, job)
            current, revision = self._load(db, job["run_id"])
            self._save(db, current, revision)
            return job


def build_router(ledger: PostgresHumanAuthority) -> APIRouter:
    router = APIRouter()

    # Existing application middleware chooses scopes by these existing path prefixes.
    @router.get("/internal/human-review/active")
    def active() -> dict[str, Any]:
        return ledger.active()

    @router.get("/internal/human-review/outbox")
    def outbox() -> dict[str, Any]:
        return ledger.outbox()

    @router.post("/internal/human-review/outbox/{identity}/delivered")
    def delivered(identity: str, body: Delivered) -> dict[str, Any]:
        return ledger.delivered(identity, body.stream_id)

    @router.get("/internal/human-review/{run_id}/dispatches")
    def jobs(run_id: str) -> dict[str, Any]:
        return ledger.jobs(run_id)

    @router.post("/internal/human-review/{run_id}/dispatches")
    def enqueue(run_id: str, body: DispatchInput) -> dict[str, Any]:
        return ledger.enqueue(run_id, body)

    @router.post("/internal/workers/human-review/dispatches/{identity}/claim")
    def claim(identity: str, body: DispatchOwner) -> dict[str, Any]:
        return ledger.claim(identity, body.worker_id)

    @router.post("/internal/workers/human-review/dispatches/{identity}/guard")
    def guard(identity: str, body: DispatchFence) -> dict[str, bool]:
        ledger.guard_dispatch(identity, body.worker_id, body.epoch)
        return {"current": True}

    @router.post("/internal/workers/human-review/dispatches/{identity}/result")
    def finish(identity: str, body: DispatchFinish) -> dict[str, Any]:
        return ledger.finish(identity, body.worker_id, body.epoch, body.result)

    @router.get("/internal/workers/human-review/dispatches/{identity}/state")
    def worker_state(identity: str, request: Request) -> dict[str, Any]:
        job = ledger.dispatch(identity)
        return {"dispatch": job, "pilot": ledger.view(job["run_id"])}

    return router
