"""Detached PostgreSQL simulation ledger; no HTTP, runtime grants or effect permits."""

from __future__ import annotations

import re
from typing import Annotated, Any, Literal, NoReturn, Self
from uuid import NAMESPACE_URL, uuid5

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)
from sqlalchemy import (
    JSON,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    func,
    inspect,
    select,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session
from sqlalchemy.schema import CreateSchema

from .errors import DomainError
from .privacy import digest

Identity = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$")
]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Tree = Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
Revision = Annotated[int, Field(ge=1, strict=True)]
Instant = Annotated[AwareDatetime, Field(strict=False)]


class Closed(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    def digest(self) -> str:
        return digest(self.model_dump(mode="json"))


class Version(Closed):
    file_id: Identity
    side: Literal["before", "after", "context"]
    sha256: Digest
    bytes: Annotated[int, Field(ge=0, le=16384, strict=True)]


class Scope(Closed):
    case_id: Identity
    project_id: Identity
    run_id: Identity
    target_execution_id: Identity
    reviewer_execution_id: Identity
    capsule_id: Identity
    reviewer_id: Identity
    developer_id: Identity
    generation: Identity
    lease_epoch: Revision
    capsule_sha256: Digest
    requirements_sha256: Digest
    recipient_sha256: Digest
    check_sha256: Digest
    request_sha256: Digest
    policy_sha256: Digest
    commit_allowed: bool = False
    base_tree_sha: Tree
    tree_sha: Tree
    check_tree_sha: Tree
    required_versions: Annotated[list[Version], Field(max_length=32)]
    criterion_ids: Annotated[list[Identity], Field(max_length=128)]
    serialized_bytes: Annotated[int, Field(ge=1, le=65536, strict=True)]
    retention_seconds: Annotated[int, Field(ge=1, le=86400, strict=True)]
    expires_at: Instant
    deadline_at: Instant

    @model_validator(mode="after")
    def coherent(self) -> Self:
        keys = [(item.file_id, item.side) for item in self.required_versions]
        if (
            len(keys) != len(set(keys))
            or len({item.file_id for item in self.required_versions}) > 16
            or len(self.criterion_ids) != len(set(self.criterion_ids))
            or sum(item.bytes for item in self.required_versions)
            > self.serialized_bytes
            or self.reviewer_id == self.developer_id
            or self.tree_sha != self.check_tree_sha
            or self.expires_at > self.deadline_at
        ):
            raise ValueError("Offline scope binding is inconsistent")
        return self


class Attempt(Closed):
    case_id: Identity
    action_id: Identity
    kind: Literal["delivery", "commit"]
    control_revision: Revision
    grant_revision: Revision
    scope_sha256: Digest
    capsule_sha256: Digest
    receipt_sha256: Digest | None = None
    judgment_sha256: Digest | None = None

    @model_validator(mode="after")
    def stage_fields(self) -> Self:
        if self.kind == "delivery" and (
            self.receipt_sha256 is not None or self.judgment_sha256 is not None
        ):
            raise ValueError("Delivery attempts do not carry commit evidence")
        return self


class Control(Closed):
    case_id: Identity
    control_revision: Revision
    decision: Literal["revoke", "cancel"]


class Receipt(Closed):
    case_id: Identity
    action_id: Identity
    scope_sha256: Digest
    request_sha256: Digest
    serialized_bytes: Annotated[int, Field(ge=1, le=65536, strict=True)]
    versions: Annotated[list[Version], Field(max_length=32)]
    outcome: Literal["not_sent", "uncertain", "simulated_ack"]

    @model_validator(mode="after")
    def unique_versions(self) -> Self:
        keys = [(item.file_id, item.side) for item in self.versions]
        if len(keys) != len(set(keys)):
            raise ValueError("Duplicate offline version identities")
        return self


class Judgment(Closed):
    case_id: Identity
    action_id: Identity
    receipt_sha256: Digest
    decision: Literal["approve", "reject", "needs_context"]
    context_sufficient: bool
    criterion_ids: Annotated[list[Identity], Field(max_length=128)]

    @model_validator(mode="after")
    def unique_criteria(self) -> Self:
        if len(self.criterion_ids) != len(set(self.criterion_ids)):
            raise ValueError("Duplicate criterion identity")
        return self


metadata = MetaData(schema="adf_review_offline")
cases = Table(
    "cases",
    metadata,
    Column("id", String(36), primary_key=True),
    Column("snapshot", JSON, nullable=False),
    Column("snapshot_sha256", String(64), nullable=False),
    Column("control_revision", Integer, nullable=False),
    Column("grant_revision", Integer, nullable=False),
    Column("state", String(16), nullable=False),
    CheckConstraint(
        "state IN ('active', 'revoked', 'cancelled')", name="offline_case_state"
    ),
)
actions = Table(
    "actions",
    metadata,
    Column("id", String(36), primary_key=True),
    Column("case_id", ForeignKey("adf_review_offline.cases.id"), nullable=False),
    Column("kind", String(16), nullable=False),
    Column("request", JSON, nullable=False),
    Column("request_sha256", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("effect_authorized", Boolean, nullable=False),
    UniqueConstraint("case_id", "kind", name="offline_one_action_per_kind"),
    CheckConstraint("kind IN ('delivery', 'commit')", name="offline_action_kind"),
    CheckConstraint("effect_authorized = false", name="offline_no_effect_authority"),
)
receipts = Table(
    "receipts",
    metadata,
    Column("id", String(36), primary_key=True),
    Column(
        "action_id",
        ForeignKey("adf_review_offline.actions.id"),
        nullable=False,
        unique=True,
    ),
    Column("request", JSON, nullable=False),
    Column("request_sha256", String(64), nullable=False),
)
judgments = Table(
    "judgments",
    metadata,
    Column("id", String(36), primary_key=True),
    Column(
        "action_id",
        ForeignKey("adf_review_offline.actions.id"),
        nullable=False,
        unique=True,
    ),
    Column("request", JSON, nullable=False),
    Column("request_sha256", String(64), nullable=False),
)


def refuse(code: str) -> NoReturn:
    raise DomainError(code, "Offline review ledger refused the record.")


class OfflineReviewLedger:
    def __init__(self, engine: Engine) -> None:
        database = engine.url.database or ""
        if engine.dialect.name != "postgresql" or not re.fullmatch(
            r"adf_api_test(?:_[a-z0-9]+)*", database
        ):
            refuse("OFFLINE_DATABASE_REQUIRED")
        self.engine = engine

    def initialize(self) -> None:
        """Explicit isolated test schema setup; never called by API startup/migrations."""
        with self.engine.begin() as connection:
            if (
                connection.scalar(select(func.current_database()))
                != self.engine.url.database
            ):
                refuse("OFFLINE_DATABASE_REQUIRED")
            if not inspect(connection).has_schema("adf_review_offline"):
                connection.execute(CreateSchema("adf_review_offline"))
            metadata.create_all(connection)

    def register(self, scope: Scope) -> None:
        with Session(self.engine) as session, session.begin():
            session.execute(
                insert(cases)
                .values(
                    id=scope.case_id,
                    snapshot=scope.model_dump(mode="json"),
                    snapshot_sha256=scope.digest(),
                    control_revision=1,
                    grant_revision=1,
                    state="active",
                )
                .on_conflict_do_nothing(index_elements=[cases.c.id])
            )
            previous = (
                session.execute(
                    select(cases).where(cases.c.id == scope.case_id).with_for_update()
                )
                .mappings()
                .one_or_none()
            )
            if previous is None or previous["snapshot_sha256"] != scope.digest():
                refuse("IDEMPOTENCY_CONFLICT")

    @staticmethod
    def _case(session: Session, case_id: str) -> tuple[dict[str, Any], Scope]:
        value = (
            session.execute(
                select(cases).where(cases.c.id == case_id).with_for_update()
            )
            .mappings()
            .one_or_none()
        )
        if value is None:
            refuse("OFFLINE_CASE_REQUIRED")
        row = dict(value)
        try:
            scope = Scope.model_validate(row["snapshot"])
        except ValidationError:
            refuse("OFFLINE_DIGEST_MISMATCH")
        if scope.digest() != row["snapshot_sha256"] or scope.case_id != case_id:
            refuse("OFFLINE_DIGEST_MISMATCH")
        return row, scope

    @staticmethod
    def _view(row: dict[str, Any], scope: Scope) -> dict[str, Any]:
        try:
            body = Attempt.model_validate(row["request"])
        except ValidationError:
            refuse("OFFLINE_DIGEST_MISMATCH")
        if (
            row["effect_authorized"] is not False
            or body.digest() != row["request_sha256"]
            or body.case_id != row["case_id"]
            or body.case_id != scope.case_id
            or body.action_id != row["id"]
            or body.kind != row["kind"]
            or body.scope_sha256 != scope.digest()
            or body.capsule_sha256 != scope.capsule_sha256
        ):
            refuse("OFFLINE_DIGEST_MISMATCH")
        return {
            "mode": "offline-simulation",
            "action_id": row["id"],
            "case_id": row["case_id"],
            "kind": row["kind"],
            "request_sha256": row["request_sha256"],
            "created_at": row["created_at"].isoformat(),
            "effect_authorized": False,
            "delivery_complete": False,
        }

    def acquire(self, request: Attempt) -> dict[str, Any]:
        with Session(self.engine) as session, session.begin():
            row, scope = self._case(session, request.case_id)
            existing = (
                session.execute(
                    select(actions).where(actions.c.id == request.action_id)
                )
                .mappings()
                .one_or_none()
            )
            if existing is not None:
                if existing["request_sha256"] != request.digest():
                    refuse("IDEMPOTENCY_CONFLICT")
                return self._view(dict(existing), scope)
            if (
                request.control_revision != row["control_revision"]
                or request.grant_revision != row["grant_revision"]
            ):
                refuse("VERSION_CONFLICT")
            if (
                request.scope_sha256 != scope.digest()
                or request.capsule_sha256 != scope.capsule_sha256
            ):
                refuse("OFFLINE_DIGEST_MISMATCH")
            if row["state"] != "active":
                refuse("OFFLINE_" + row["state"].upper())
            # Transaction time may precede waiting for this lock; use live DB time after lock acquisition.
            now = session.scalar(select(func.clock_timestamp()))
            if now is None or scope.expires_at <= now or scope.deadline_at <= now:
                refuse("GRANT_EXPIRED")
            if session.execute(
                select(actions.c.id).where(
                    actions.c.case_id == request.case_id, actions.c.kind == request.kind
                )
            ).first():
                refuse("ATTEMPT_CONSUMED")
            if request.kind == "commit":
                self._commit_evidence(session, scope, request)
            session.execute(
                insert(actions)
                .values(
                    id=request.action_id,
                    case_id=request.case_id,
                    kind=request.kind,
                    request=request.model_dump(mode="json"),
                    request_sha256=request.digest(),
                    created_at=now,
                    effect_authorized=False,
                )
                .on_conflict_do_nothing(index_elements=[actions.c.id])
            )
            result = (
                session.execute(
                    select(actions).where(actions.c.id == request.action_id)
                )
                .mappings()
                .one()
            )
            if result["request_sha256"] != request.digest():
                refuse("IDEMPOTENCY_CONFLICT")
            return self._view(dict(result), scope)

    def control(self, request: Control) -> dict[str, Any]:
        with Session(self.engine) as session, session.begin():
            row, _ = self._case(session, request.case_id)
            if request.control_revision != row["control_revision"]:
                refuse("VERSION_CONFLICT")
            state = "revoked" if request.decision == "revoke" else "cancelled"
            if row["state"] != "active":
                refuse("OFFLINE_" + row["state"].upper())
            revision = row["control_revision"] + 1
            grant_revision = row["grant_revision"] + int(request.decision == "revoke")
            session.execute(
                cases.update()
                .where(cases.c.id == request.case_id)
                .values(
                    state=state,
                    control_revision=revision,
                    grant_revision=grant_revision,
                )
            )
            return {
                "mode": "offline-simulation",
                "case_id": request.case_id,
                "state": state,
                "control_revision": revision,
                "grant_revision": grant_revision,
                "effect_authorized": False,
            }

    @staticmethod
    def _receipt_view(
        value: dict[str, Any], scope: Scope, action_id: str
    ) -> dict[str, Any]:
        try:
            body = Receipt.model_validate(value["request"])
        except ValidationError:
            refuse("OFFLINE_DIGEST_MISMATCH")
        if (
            body.digest() != value["request_sha256"]
            or body.case_id != scope.case_id
            or body.action_id != value["action_id"]
            or body.action_id != action_id
            or value["id"] != str(uuid5(NAMESPACE_URL, action_id + ":offline-receipt"))
            or body.scope_sha256 != scope.digest()
            or body.request_sha256 != scope.request_sha256
            or body.serialized_bytes != scope.serialized_bytes
        ):
            refuse("OFFLINE_DIGEST_MISMATCH")
        expected = {
            (item.file_id, item.side): item.model_dump()
            for item in scope.required_versions
        }
        actual = {
            (item.file_id, item.side): item.model_dump() for item in body.versions
        }
        complete = body.outcome == "simulated_ack" and actual == expected
        return {
            "mode": "offline-simulation",
            "receipt_id": value["id"],
            "action_id": value["action_id"],
            "receipt_sha256": body.digest(),
            "outcome": body.outcome,
            "simulation_complete": complete,
            "delivery_complete": False,
            "effect_authorized": False,
        }

    def record_receipt(self, body: Receipt) -> dict[str, Any]:
        with Session(self.engine) as session, session.begin():
            _, scope = self._case(session, body.case_id)
            action = (
                session.execute(
                    select(actions).where(
                        actions.c.id == body.action_id,
                        actions.c.case_id == body.case_id,
                        actions.c.kind == "delivery",
                    )
                )
                .mappings()
                .one_or_none()
            )
            if action is None:
                refuse("OFFLINE_ACTION_REQUIRED")
            self._view(dict(action), scope)
            previous = (
                session.execute(
                    select(receipts).where(receipts.c.action_id == body.action_id)
                )
                .mappings()
                .one_or_none()
            )
            if previous is not None:
                if previous["request_sha256"] != body.digest():
                    refuse("IDEMPOTENCY_CONFLICT")
                return self._receipt_view(dict(previous), scope, action["id"])
            if (
                body.scope_sha256 != scope.digest()
                or body.request_sha256 != scope.request_sha256
                or body.serialized_bytes != scope.serialized_bytes
            ):
                refuse("OFFLINE_DIGEST_MISMATCH")
            receipt_id = str(uuid5(NAMESPACE_URL, body.action_id + ":offline-receipt"))
            session.execute(
                receipts.insert().values(
                    id=receipt_id,
                    action_id=body.action_id,
                    request=body.model_dump(mode="json"),
                    request_sha256=body.digest(),
                )
            )
            result = (
                session.execute(select(receipts).where(receipts.c.id == receipt_id))
                .mappings()
                .one()
            )
            return self._receipt_view(dict(result), scope, action["id"])

    @staticmethod
    def _judgment_view(
        row: dict[str, Any], scope: Scope, receipt: dict[str, Any]
    ) -> dict[str, Any]:
        try:
            body = Judgment.model_validate(row["request"])
        except ValidationError:
            refuse("OFFLINE_DIGEST_MISMATCH")
        if (
            body.digest() != row["request_sha256"]
            or body.case_id != scope.case_id
            or body.action_id != row["action_id"]
            or body.action_id != receipt["action_id"]
            or row["id"]
            != str(uuid5(NAMESPACE_URL, body.action_id + ":offline-judgment"))
            or body.receipt_sha256 != receipt["receipt_sha256"]
        ):
            refuse("OFFLINE_DIGEST_MISMATCH")
        return {
            "mode": "offline-simulation",
            "judgment_id": row["id"],
            "action_id": row["action_id"],
            "judgment_sha256": body.digest(),
            "decision": body.decision,
            "context_sufficient": body.context_sufficient,
            "effect_authorized": False,
        }

    def record_judgment(self, body: Judgment) -> dict[str, Any]:
        with Session(self.engine) as session, session.begin():
            _, scope = self._case(session, body.case_id)
            action = (
                session.execute(
                    select(actions).where(
                        actions.c.id == body.action_id,
                        actions.c.case_id == body.case_id,
                        actions.c.kind == "delivery",
                    )
                )
                .mappings()
                .one_or_none()
            )
            if action is None:
                refuse("OFFLINE_REVIEW_REQUIRED")
            self._view(dict(action), scope)
            receipt = (
                session.execute(
                    select(receipts).where(receipts.c.action_id == action["id"])
                )
                .mappings()
                .one_or_none()
            )
            if receipt is None:
                refuse("OFFLINE_REVIEW_REQUIRED")
            view = self._receipt_view(dict(receipt), scope, action["id"])
            if body.receipt_sha256 != view["receipt_sha256"]:
                refuse("OFFLINE_REVIEW_REQUIRED")
            if body.decision == "approve" and (
                not view["simulation_complete"]
                or not body.context_sufficient
                or set(body.criterion_ids) != set(scope.criterion_ids)
            ):
                refuse("OFFLINE_REVIEW_REQUIRED")
            previous = (
                session.execute(
                    select(judgments).where(judgments.c.action_id == body.action_id)
                )
                .mappings()
                .one_or_none()
            )
            if previous is not None:
                if previous["request_sha256"] != body.digest():
                    refuse("IDEMPOTENCY_CONFLICT")
                return self._judgment_view(dict(previous), scope, view)
            identity = str(uuid5(NAMESPACE_URL, body.action_id + ":offline-judgment"))
            session.execute(
                judgments.insert().values(
                    id=identity,
                    action_id=body.action_id,
                    request=body.model_dump(mode="json"),
                    request_sha256=body.digest(),
                )
            )
            row = (
                session.execute(select(judgments).where(judgments.c.id == identity))
                .mappings()
                .one()
            )
            return self._judgment_view(dict(row), scope, view)

    def _commit_evidence(
        self, session: Session, scope: Scope, request: Attempt
    ) -> None:
        if not scope.commit_allowed:
            refuse("OFFLINE_REVIEW_REQUIRED")
        delivery = (
            session.execute(
                select(actions).where(
                    actions.c.case_id == scope.case_id, actions.c.kind == "delivery"
                )
            )
            .mappings()
            .one_or_none()
        )
        if delivery is None:
            refuse("OFFLINE_REVIEW_REQUIRED")
        self._view(dict(delivery), scope)
        receipt = (
            session.execute(
                select(receipts).where(receipts.c.action_id == delivery["id"])
            )
            .mappings()
            .one_or_none()
        )
        judgment = (
            session.execute(
                select(judgments).where(judgments.c.action_id == delivery["id"])
            )
            .mappings()
            .one_or_none()
        )
        if receipt is None or judgment is None:
            refuse("OFFLINE_REVIEW_REQUIRED")
        received = self._receipt_view(dict(receipt), scope, delivery["id"])
        reviewed = self._judgment_view(dict(judgment), scope, received)
        body = Judgment.model_validate(judgment["request"])
        if (
            not received["simulation_complete"]
            or reviewed["decision"] != "approve"
            or not reviewed["context_sufficient"]
            or set(body.criterion_ids) != set(scope.criterion_ids)
            or body.receipt_sha256 != received["receipt_sha256"]
            or request.receipt_sha256 != received["receipt_sha256"]
            or request.judgment_sha256 != reviewed["judgment_sha256"]
        ):
            refuse("OFFLINE_REVIEW_REQUIRED")

    @staticmethod
    def native_delivery() -> None:
        refuse("REVIEW_CAPABILITY_UNVERIFIED")
