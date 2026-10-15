"""Constructor-injected offline human protocol; never an operational execution grant.

The strict dedicated SQLite constructor is for synthetic qualification. A separate
human_dispatch adapter supplies migrated PostgreSQL/queue storage; neither
constructor admits native providers or changes operational execution permissions.
"""

from __future__ import annotations

import copy
import hashlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal, Self
from uuid import NAMESPACE_URL, uuid4, uuid5

from fastapi import APIRouter, Header, Request
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import (
    JSON,
    Column,
    Integer,
    MetaData,
    String,
    Table,
    create_engine,
    inspect,
    select,
    update,
)
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import ArgumentError, IntegrityError

from .errors import DomainError
from .privacy import digest

PROTOCOL = "human-exact-tree-v1"
Identity = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$")
]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Tree = Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
Positive = Annotated[int, Field(ge=1, strict=True)]


class Closed(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    @model_validator(mode="before")
    @classmethod
    def exact_flags(cls, data: Any) -> Any:
        if isinstance(data, dict):
            for key in (
                "writers_stopped",
                "checks_passed",
                "trusted_non_sensitive",
                "python_stdlib_only",
            ):
                if key in data and type(data[key]) is not bool:
                    raise ValueError("Boolean evidence requires an exact boolean")
        return data


class PilotTask(Closed):
    task_id: Identity
    producer_execution_id: Identity
    criteria_sha256: Digest
    checks_sha256: Digest
    scope_sha256: Digest


class PilotSpec(Closed):
    protocol: Literal["human-exact-tree-v1"]
    mode: Literal["offline-synthetic"]
    run_id: Identity
    project_id: Identity
    root_base_sha: Tree
    policy_sha256: Digest
    workflow_sha256: Digest
    deadline_at: Annotated[AwareDatetime, Field(strict=False)]
    trusted_non_sensitive: Literal[True]
    python_stdlib_only: Literal[True]
    integration_criteria_sha256: Digest
    integration_checks_sha256: Digest
    integration_scope_sha256: Digest
    tasks: Annotated[list[PilotTask], Field(min_length=1, max_length=3)]

    @model_validator(mode="after")
    def independent(self) -> Self:
        if len({t.task_id for t in self.tasks}) != len(self.tasks) or len(
            {t.producer_execution_id for t in self.tasks}
        ) != len(self.tasks):
            raise ValueError("Independent task identities required")
        return self


class PreviewMetadata(Closed):
    protocol: Literal["human-exact-tree-v1"]
    preview_id: Identity
    run_id: Identity
    phase: Literal["task", "integration"]
    task_id: Identity | None
    producer_execution_id: Identity
    producer_epoch: Positive
    writers_stopped: Literal[True]
    root_base_sha: Tree
    base_tree_sha: Tree
    tree_sha: Tree
    check_tree_sha: Tree
    criteria_sha256: Digest
    checks_sha256: Digest
    scope_sha256: Digest
    check_results_sha256: Digest
    checks_passed: Literal[True]
    preview_sha256: Digest
    selected_paths: Annotated[int, Field(ge=1, le=8, strict=True)]
    version_count: Annotated[int, Field(ge=1, le=16, strict=True)]
    serialized_bytes: Annotated[int, Field(ge=1, le=65536, strict=True)]
    ordered_task_commits: Annotated[list[Tree], Field(max_length=3)]

    @model_validator(mode="after")
    def coherent(self) -> Self:
        if self.tree_sha != self.check_tree_sha or (self.phase == "task") != (
            self.task_id is not None
        ):
            raise ValueError("Exact phase and checked tree required")
        if self.phase == "task" and self.ordered_task_commits:
            raise ValueError("Dependent tasks are excluded")
        if len(set(self.ordered_task_commits)) != len(self.ordered_task_commits):
            raise ValueError("Duplicate lineage")
        return self


class HumanDecision(Closed):
    protocol: Literal["human-exact-tree-v1"]
    revision: Positive
    preview_sha256: Digest
    binding_sha256: Digest
    decision: Literal["approve", "reject", "needs-context"]
    sufficient_context: bool
    reason: Literal["criteria-met", "defect", "context-missing"]

    @model_validator(mode="after")
    def semantic(self) -> Self:
        reasons = {
            "approve": "criteria-met",
            "reject": "defect",
            "needs-context": "context-missing",
        }
        if self.reason != reasons[self.decision] or (
            self.decision == "approve" and not self.sufficient_context
        ):
            raise ValueError("Explicit semantic decision required")
        return self


class GitObservation(Closed):
    ref_sha: Tree | None
    commit_exists: bool
    ref_symbolic: bool = False
    tree_sha: Tree | None = None
    parent_sha: Tree | None = None


class Control(Closed):
    action: Literal["pause", "resume", "cancel", "invalidate"]


class Begin(Closed):
    ticket_id: Identity
    lease_id: Identity


def commit_bytes(plan: dict[str, Any]) -> bytes:
    """Deterministic ASCII Git object with a fixed identity and no user text."""
    stamp = str(plan["timestamp"])
    return (
        f"tree {plan['tree_sha']}\nparent {plan['parent_sha']}"
        f"\nauthor ADF Human Pilot <adf-pilot@localhost> {stamp} +0000"
        f"\ncommitter ADF Human Pilot <adf-pilot@localhost> {stamp} +0000\n\n"
        f"ADF human-reviewed {plan['phase']} {plan['ticket_id']}\n"
    ).encode("ascii")


def fail(code: str = "HUMAN_REVIEW_REQUIRED") -> DomainError:
    return DomainError(
        code, "The closed offline human-review contract refused this operation."
    )


_metadata = MetaData()
_runs = Table(
    "offline_human_pilots",
    _metadata,
    Column("id", String(36), primary_key=True),
    Column("revision", Integer, nullable=False),
    Column("active_slot", String(32), unique=True, nullable=True),
    Column("state", JSON, nullable=False),
)


class HumanReviewLedger:
    """Durable CAS authority for the injected synthetic facade, not native effects."""

    def __init__(self, url: str, *, now: Callable[[], datetime] | None = None) -> None:
        try:
            parsed = make_url(url)
        except (ArgumentError, ValueError) as exc:
            raise fail("OFFLINE_STORE_REQUIRED") from exc
        database = parsed.database or ""
        # Only plain file paths are admitted; URI/VFS options can select memory stores.
        if (
            parsed.drivername != "sqlite+pysqlite"
            or database in {"", ":memory:"}
            or database.casefold().startswith("file:")
            or parsed.query
            or any((parsed.host, parsed.username, parsed.password, parsed.port))
        ):
            raise fail("OFFLINE_STORE_REQUIRED")
        self._table = _runs
        self.url = url
        self.engine = create_engine(url, connect_args={"check_same_thread": False})
        if set(inspect(self.engine).get_table_names()) - {_runs.name}:
            raise fail("OFFLINE_STORE_REQUIRED")
        _metadata.create_all(self.engine)
        self.now = now or (lambda: datetime.now(UTC))

    def _time(self) -> datetime:
        now = self.now()
        if now.tzinfo is None:
            raise fail("HUMAN_CLOCK_INVALID")
        return now.astimezone(UTC)

    def _load(self, db: Connection, run_id: str) -> tuple[dict[str, Any], int]:
        row = (
            db.execute(
                select(self._table).where(self._table.c.id == run_id).with_for_update()
            )
            .mappings()
            .first()
        )
        if row is None:
            raise fail("HUMAN_RUN_MISSING")
        state = copy.deepcopy(row["state"])
        if "repair_lineage" not in state:
            # Older synthetic stores retain immutable rejection evidence in tickets.
            state["repair_lineage"] = {
                self._key(ticket["metadata"]): {
                    "ticket_id": ticket["id"],
                    "tree_sha": ticket["metadata"]["tree_sha"],
                    "producer_epoch": ticket["metadata"]["producer_epoch"],
                }
                for ticket in state["tickets"]
                if (ticket.get("decision") or {}).get("decision") == "reject"
            }
        return state, int(row["revision"])

    def _hold_slot(self, db: Connection, state: dict[str, Any]) -> bool:
        return any(intent["state"] != "published" for intent in state["intents"])

    def _save(self, db: Connection, state: dict[str, Any], revision: int) -> None:
        unsettled = self._hold_slot(db, state)
        slot = (
            None
            if state["status"] in {"cancelled", "completed"} and not unsettled
            else "offline-pilot"
        )
        changed = db.execute(
            update(self._table)
            .where(
                self._table.c.id == state["spec"]["run_id"],
                self._table.c.revision == revision,
            )
            .values(state=state, revision=revision + 1, active_slot=slot)
        )
        if changed.rowcount != 1:
            raise fail("VERSION_CONFLICT")

    def _refresh(self, state: dict[str, Any]) -> None:
        for ticket in state["tickets"]:
            if digest(ticket["metadata"]) != ticket["metadata_sha256"]:
                raise fail("HUMAN_EVIDENCE_CHANGED")
            if (
                ticket["state"] in {"pending", "approved"}
                and datetime.fromisoformat(ticket["expires_at"]) <= self._time()
            ):
                ticket["state"] = "expired"

    def _running(self, state: dict[str, Any]) -> None:
        if (
            state["status"] != "running"
            or datetime.fromisoformat(state["spec"]["deadline_at"]) <= self._time()
        ):
            raise fail("HUMAN_RUN_BLOCKED")

    @staticmethod
    def _key(meta: dict[str, Any]) -> str:
        return str(meta["task_id"]) if meta["phase"] == "task" else "integration"

    def _ticket(
        self, state: dict[str, Any], ticket_id: str, *, approved: bool = False
    ) -> dict[str, Any]:
        self._refresh(state)
        tickets: list[dict[str, Any]] = state["tickets"]
        ticket = next((row for row in tickets if row["id"] == ticket_id), None)
        if (
            ticket is None
            or state["current"].get(self._key(ticket["metadata"])) != ticket_id
        ):
            raise fail("HUMAN_EVIDENCE_CHANGED")
        if ticket["authority_revision"] != state["authority_revision"] or ticket[
            "state"
        ] not in (
            {"approved"}
            if approved
            else {"pending", "approved", "reject", "needs-context"}
        ):
            raise fail()
        return ticket

    @staticmethod
    def _replay(state: dict[str, Any], key: str, body: Any) -> str | None:
        if (
            not key
            or len(key) > 128
            or not key.isascii()
            or any(ord(c) < 33 for c in key)
        ):
            raise fail("IDEMPOTENCY_CONFLICT")
        prior = state["commands"].get(key)
        if prior and prior["hash"] != digest(body):
            raise fail("IDEMPOTENCY_CONFLICT")
        return str(prior["id"]) if prior else None

    @staticmethod
    def _remember(state: dict[str, Any], key: str, body: Any, identity: str) -> None:
        if len(state["commands"]) >= 128:
            raise fail("QUOTA_EXCEEDED")
        state["commands"][key] = {"hash": digest(body), "id": identity}

    @staticmethod
    def _settled(state: dict[str, Any]) -> None:
        if any(row["state"] != "published" for row in state["intents"]):
            raise fail("EXECUTION_UNCERTAIN")

    def create(self, spec: PilotSpec) -> dict[str, Any]:
        body = spec.model_dump(mode="json")
        if not self._time() < spec.deadline_at <= self._time() + timedelta(hours=3):
            raise fail("HUMAN_DEADLINE_INVALID")
        try:
            with self.engine.begin() as db:
                existing = (
                    db.execute(
                        select(self._table).where(self._table.c.id == spec.run_id)
                    )
                    .mappings()
                    .first()
                )
                if existing:
                    if existing["state"]["spec"] != body:
                        raise fail("IDEMPOTENCY_CONFLICT")
                    return copy.deepcopy(existing["state"])
                state: dict[str, Any] = {
                    "spec": body,
                    "status": "running",
                    "authority_revision": 1,
                    "tickets": [],
                    "current": {},
                    "commands": {},
                    "leases": {},
                    "epoch": 0,
                    "intents": [],
                    "preparations": {},
                    "accepted": {},
                    "repair_grants": [],
                    "repairs": {},
                    "repair_lineage": {},
                    "native_delivery_complete": False,
                    "execution_allowed": False,
                }
                db.execute(
                    self._table.insert().values(
                        id=spec.run_id,
                        revision=1,
                        active_slot="offline-pilot",
                        state=state,
                    )
                )
                return state
        except IntegrityError as exc:
            raise fail("HUMAN_PILOT_BUSY") from exc

    def view(self, run_id: str) -> dict[str, Any]:
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            self._refresh(state)
            self._save(db, state, revision)
            return state

    def publish(
        self, run_id: str, metadata: PreviewMetadata, key: str
    ) -> dict[str, Any]:
        meta = metadata.model_dump(mode="json")
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            replay = self._replay(state, key, {"publish": meta})
            if replay:
                self._refresh(state)
                self._save(db, state, revision)
                return next(t for t in state["tickets"] if t["id"] == replay)
            self._running(state)
            self._settled(state)
            spec = state["spec"]
            if (
                meta["run_id"] != run_id
                or meta["root_base_sha"] != spec["root_base_sha"]
            ):
                raise fail("HUMAN_EVIDENCE_CHANGED")
            phase = self._key(meta)
            if metadata.phase == "task":
                task = next(
                    (t for t in spec["tasks"] if t["task_id"] == metadata.task_id), None
                )
                if (
                    task is None
                    or phase in state["accepted"]
                    or any(
                        meta[k] != task[k]
                        for k in (
                            "producer_execution_id",
                            "criteria_sha256",
                            "checks_sha256",
                            "scope_sha256",
                        )
                    )
                ):
                    raise fail("HUMAN_EVIDENCE_CHANGED")
            else:
                commits = [state["accepted"].get(t["task_id"]) for t in spec["tasks"]]
                if (
                    None in commits
                    or meta["ordered_task_commits"] != commits
                    or meta["producer_execution_id"]
                    != str(uuid5(NAMESPACE_URL, run_id + ":human-integration"))
                ):
                    raise fail("HUMAN_INTEGRATION_REQUIRED")
                if (
                    meta["criteria_sha256"] != spec["integration_criteria_sha256"]
                    or meta["checks_sha256"] != spec["integration_checks_sha256"]
                    or meta["scope_sha256"] != spec["integration_scope_sha256"]
                ):
                    raise fail("HUMAN_EVIDENCE_CHANGED")
            lineage = state["repair_lineage"].get(phase)
            if lineage:
                candidate = lineage.get("repair_candidate", lineage)
                if candidate["tree_sha"] != meta["tree_sha"]:
                    if (
                        lineage["ticket_id"] not in state["repair_grants"]
                        or state["repairs"].get(phase, 0) >= 1
                        or meta["producer_epoch"] <= lineage["producer_epoch"]
                    ):
                        raise fail("HUMAN_REPAIR_REQUIRED")
                    state["repairs"][phase] = 1
                    lineage["repair_candidate"] = {
                        "tree_sha": meta["tree_sha"],
                        "producer_epoch": meta["producer_epoch"],
                    }
                elif meta["producer_epoch"] < candidate["producer_epoch"]:
                    raise fail("HUMAN_REPAIR_REQUIRED")
            if len(state["tickets"]) >= 32:
                raise fail("QUOTA_EXCEEDED")
            for old in state["tickets"]:
                if self._key(old["metadata"]) in {phase, "integration"} and old[
                    "state"
                ] in {"pending", "approved"}:
                    old["state"] = "invalidated"
            identity = str(uuid4())
            binding = digest(
                {
                    "spec": spec,
                    "authority_revision": state["authority_revision"],
                    "metadata": meta,
                }
            )
            ticket = {
                "id": identity,
                "revision": 1,
                "metadata": meta,
                "metadata_sha256": digest(meta),
                "binding_sha256": binding,
                "authority_revision": state["authority_revision"],
                "issued_at": self._time().isoformat(),
                "expires_at": min(
                    self._time() + timedelta(minutes=30),
                    datetime.fromisoformat(spec["deadline_at"]),
                ).isoformat(),
                "state": "pending",
                "decision": None,
                "native_delivery_complete": False,
                "execution_allowed": False,
            }
            state["tickets"].append(ticket)
            state["current"][phase] = identity
            self._remember(state, key, {"publish": meta}, identity)
            self._save(db, state, revision)
            return ticket

    def decide(
        self, run_id: str, ticket_id: str, decision: HumanDecision, key: str
    ) -> dict[str, Any]:
        body = {"decision": decision.model_dump(mode="json"), "ticket_id": ticket_id}
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            replay = self._replay(state, key, body)
            if replay:
                self._refresh(state)
                self._save(db, state, revision)
                return next(t for t in state["tickets"] if t["id"] == replay)
            self._running(state)
            ticket = self._ticket(state, ticket_id)
            if (
                ticket["state"] != "pending"
                or decision.revision != ticket["revision"]
                or decision.preview_sha256 != ticket["metadata"]["preview_sha256"]
                or decision.binding_sha256 != ticket["binding_sha256"]
            ):
                raise fail("HUMAN_EVIDENCE_CHANGED")
            ticket["decision"] = {
                **decision.model_dump(mode="json"),
                "principal": "admin",
                "decided_at": self._time().isoformat(),
            }
            ticket["state"] = (
                "approved" if decision.decision == "approve" else decision.decision
            )
            if decision.decision == "reject":
                state["repair_lineage"][self._key(ticket["metadata"])] = {
                    "ticket_id": ticket_id,
                    "tree_sha": ticket["metadata"]["tree_sha"],
                    "producer_epoch": ticket["metadata"]["producer_epoch"],
                }
            self._remember(state, key, body, ticket_id)
            self._save(db, state, revision)
            return ticket

    def control(self, run_id: str, action: str) -> dict[str, Any]:
        if action not in {"pause", "resume", "cancel", "invalidate"}:
            raise fail("INVALID_REQUEST")
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            if state["status"] in {"cancelled", "completed"}:
                raise fail("HUMAN_RUN_BLOCKED")
            state["authority_revision"] += 1
            state["status"] = {
                "pause": "paused",
                "resume": "running",
                "cancel": "cancelled",
            }.get(action, state["status"])
            for ticket in state["tickets"]:
                if ticket["state"] in {"pending", "approved"}:
                    ticket["state"] = "invalidated"
            state["leases"] = {}
            self._save(db, state, revision)
            return state

    def repair(self, run_id: str, ticket_id: str) -> dict[str, Any]:
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            self._running(state)
            ticket = next((t for t in state["tickets"] if t["id"] == ticket_id), None)
            if ticket is None:
                raise fail("HUMAN_REPAIR_REQUIRED")
            phase = self._key(ticket["metadata"])
            lineage = state["repair_lineage"].get(phase, {})
            if (
                ticket["state"] != "reject"
                or ticket["authority_revision"] != state["authority_revision"]
                or lineage.get("ticket_id") != ticket_id
                or phase == "integration"
                or state["repairs"].get(phase, 0)
            ):
                raise fail("HUMAN_REPAIR_REQUIRED")
            if ticket_id not in state["repair_grants"]:
                state["repair_grants"].append(ticket_id)
            self._save(db, state, revision)
            return {"ticket_id": ticket_id, "maximum_fresh_repairs": 1}

    def lease(self, run_id: str, ticket_id: str) -> dict[str, Any]:
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            self._running(state)
            self._settled(state)
            ticket = self._ticket(state, ticket_id, approved=True)
            state["epoch"] += 1
            lease = {
                "id": str(uuid4()),
                "epoch": state["epoch"],
                "ticket_id": ticket_id,
                "expires_at": min(
                    self._time() + timedelta(seconds=45),
                    datetime.fromisoformat(ticket["expires_at"]),
                ).isoformat(),
            }
            state["leases"] = {lease["id"]: lease}
            self._save(db, state, revision)
            return lease

    def begin(
        self, run_id: str, ticket_id: str, lease_id: str, key: str
    ) -> dict[str, Any]:
        body = {"begin": ticket_id, "lease_id": lease_id}
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            replay = self._replay(state, key, body)
            if replay:
                return {
                    **next(i for i in state["intents"] if i["id"] == replay),
                    "replayed": True,
                }
            self._running(state)
            self._settled(state)
            ticket = self._ticket(state, ticket_id, approved=True)
            if any(i["ticket_id"] == ticket_id for i in state["intents"]):
                raise fail("EXECUTION_UNCERTAIN")
            lease = state["leases"].get(lease_id)
            if (
                not lease
                or lease["ticket_id"] != ticket_id
                or datetime.fromisoformat(lease["expires_at"]) <= self._time()
            ):
                raise fail("LEASE_STALE")
            meta = ticket["metadata"]
            ref = (
                "refs/heads/factory/integration/" + run_id
                if meta["phase"] == "integration"
                else "refs/heads/factory/task/"
                + meta["task_id"]
                + "/"
                + meta["producer_execution_id"]
            )
            intent: dict[str, Any] = {
                "id": str(uuid4()),
                "protocol": PROTOCOL,
                "run_id": run_id,
                "ticket_id": ticket_id,
                "phase": meta["phase"],
                "task_id": meta["task_id"],
                "tree_sha": meta["tree_sha"],
                "parent_sha": state["spec"]["root_base_sha"],
                "ref": ref,
                "expected_old_sha": "0" * 40
                if meta["phase"] == "integration"
                else state["spec"]["root_base_sha"],
                "timestamp": int(self._time().timestamp()),
                "lease_epoch": lease["epoch"],
                "state": "cutoff",
                "effect_expires_at": lease["expires_at"],
                "authority_revision": state["authority_revision"],
                "preview_sha256": meta["preview_sha256"],
                "binding_sha256": ticket["binding_sha256"],
            }
            raw = commit_bytes(intent)
            intent["commit_sha"] = hashlib.sha1(
                b"commit " + str(len(raw)).encode("ascii") + b"\0" + raw,
                usedforsecurity=False,
            ).hexdigest()
            state["intents"].append(intent)
            state["leases"] = {}
            self._remember(state, key, body, intent["id"])
            self._save(db, state, revision)
            return {**intent, "replayed": False}

    def prepare(self, run_id: str, key: str) -> dict[str, Any]:
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            body = {"prepare": True}
            replay = self._replay(state, key, body)
            if replay:
                return {**state["preparations"][replay], "replayed": True}
            self._running(state)
            self._settled(state)
            lineage = [
                state["accepted"].get(task["task_id"])
                for task in state["spec"]["tasks"]
            ]
            if None in lineage:
                raise fail("HUMAN_INTEGRATION_REQUIRED")
            state["epoch"] += 1
            grant = {
                "id": str(uuid4()),
                "kind": "integration-prepare",
                "run_id": run_id,
                "epoch": state["epoch"],
                "authority_revision": state["authority_revision"],
                "expires_at": min(
                    self._time() + timedelta(seconds=45),
                    datetime.fromisoformat(state["spec"]["deadline_at"]),
                ).isoformat(),
                "root_base_sha": state["spec"]["root_base_sha"],
                "ordered_task_commits": lineage,
            }
            state["preparations"][grant["id"]] = grant
            self._remember(state, key, body, grant["id"])
            self._save(db, state, revision)
            return {**grant, "replayed": False}

    def guard(self, run_id: str, action_id: str) -> None:
        with self.engine.begin() as db:
            state, _revision = self._load(db, run_id)
            self._running(state)
            grant = state["preparations"].get(action_id)
            if grant is None:
                grant = next(
                    (
                        row
                        for row in state["intents"]
                        if row["id"] == action_id and row["state"] == "cutoff"
                    ),
                    None,
                )
            if (
                grant is None
                or grant["authority_revision"] != state["authority_revision"]
            ):
                raise fail("LEASE_STALE")
            expiry = grant.get("effect_expires_at", grant.get("expires_at"))
            if expiry is None or datetime.fromisoformat(expiry) <= self._time():
                raise fail("LEASE_STALE")

    def reconcile(
        self, run_id: str, intent_id: str, observation: GitObservation
    ) -> dict[str, Any]:
        with self.engine.begin() as db:
            state, revision = self._load(db, run_id)
            intent = next(
                (row for row in state["intents"] if row["id"] == intent_id), None
            )
            if intent is None:
                raise fail("HUMAN_INTENT_MISSING")
            exact = (
                observation.commit_exists
                and observation.tree_sha == intent["tree_sha"]
                and observation.parent_sha == intent["parent_sha"]
            )
            old = (
                None
                if intent["expected_old_sha"] == "0" * 40
                else intent["expected_old_sha"]
            )
            if observation.ref_symbolic:
                outcome = "uncertain"
            elif observation.ref_sha == intent["commit_sha"] and exact:
                outcome = "published"
            elif observation.ref_sha == old and exact:
                outcome = "object-only"
            elif (
                observation.ref_sha == old
                and not observation.commit_exists
                and observation.tree_sha is None
                and observation.parent_sha is None
            ):
                outcome = "not-applied"
            else:
                outcome = "uncertain"
            if intent["state"] == "published" and outcome != "published":
                raise fail("EXECUTION_UNCERTAIN")
            intent["state"] = outcome
            if outcome == "published":
                if intent["phase"] == "task":
                    state["accepted"][intent["task_id"]] = intent["commit_sha"]
                elif state["status"] != "cancelled":
                    state["status"] = "completed"
            self._save(db, state, revision)
            return copy.deepcopy(intent)


def build_router(ledger: HumanReviewLedger) -> APIRouter:
    """Mounted only by explicit constructor injection; auth comes from API middleware."""
    router = APIRouter()

    def principal(request: Request, expected: str) -> None:
        if getattr(request.state, "principal", None) != expected:
            raise DomainError("AUTH_REQUIRED", "Scoped authority required.", 403)

    @router.get("/api/human-review/capability")
    def capability() -> dict[str, Any]:
        return {
            "protocol": PROTOCOL,
            "mode": "offline-synthetic",
            "native_delivery_complete": False,
            "execution_allowed": False,
        }

    @router.post("/api/human-review/pilots")
    def create(body: PilotSpec, request: Request) -> dict[str, Any]:
        principal(request, "admin")
        return ledger.create(body)

    @router.get("/api/human-review/pilots/{run_id}")
    def view(run_id: str, request: Request) -> dict[str, Any]:
        principal(request, "admin")
        return ledger.view(run_id)

    @router.post("/api/human-review/pilots/{run_id}/tickets/{ticket_id}/decision")
    def decision(
        run_id: str,
        ticket_id: str,
        body: HumanDecision,
        request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key"),
    ) -> dict[str, Any]:
        principal(request, "admin")
        return ledger.decide(run_id, ticket_id, body, idempotency_key)

    @router.post("/api/human-review/pilots/{run_id}/control")
    def control(run_id: str, body: Control, request: Request) -> dict[str, Any]:
        principal(request, "admin")
        return ledger.control(run_id, body.action)

    @router.post("/api/human-review/pilots/{run_id}/tickets/{ticket_id}/repair")
    def repair(run_id: str, ticket_id: str, request: Request) -> dict[str, Any]:
        principal(request, "admin")
        return ledger.repair(run_id, ticket_id)

    @router.get("/internal/human-review/{run_id}/state")
    def orchestrator_state(run_id: str, request: Request) -> dict[str, Any]:
        principal(request, "orchestrator")
        return ledger.view(run_id)

    @router.post("/internal/workers/human-review/{run_id}/previews")
    def publish(
        run_id: str,
        body: PreviewMetadata,
        request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key"),
    ) -> dict[str, Any]:
        principal(request, "worker")
        return ledger.publish(run_id, body, idempotency_key)

    @router.post("/internal/workers/human-review/{run_id}/tickets/{ticket_id}/lease")
    def lease(run_id: str, ticket_id: str, request: Request) -> dict[str, Any]:
        principal(request, "worker")
        return ledger.lease(run_id, ticket_id)

    @router.post("/internal/workers/human-review/{run_id}/intents")
    def begin(
        run_id: str,
        body: Begin,
        request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key"),
    ) -> dict[str, Any]:
        principal(request, "worker")
        return ledger.begin(run_id, body.ticket_id, body.lease_id, idempotency_key)

    @router.post("/internal/workers/human-review/{run_id}/prepare")
    def prepare(
        run_id: str,
        request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key"),
    ) -> dict[str, Any]:
        principal(request, "worker")
        return ledger.prepare(run_id, idempotency_key)

    @router.post("/internal/workers/human-review/{run_id}/actions/{action_id}/guard")
    def guard(run_id: str, action_id: str, request: Request) -> dict[str, bool]:
        principal(request, "worker")
        ledger.guard(run_id, action_id)
        return {"current": True}

    @router.post(
        "/internal/workers/human-review/{run_id}/intents/{intent_id}/reconcile"
    )
    def reconcile(
        run_id: str, intent_id: str, body: GitObservation, request: Request
    ) -> dict[str, Any]:
        principal(request, "worker")
        return ledger.reconcile(run_id, intent_id, body)

    return router
