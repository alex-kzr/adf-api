"""Actual mapped authority and queue routes on isolated SQLite, not PostgreSQL proof."""

import importlib
from datetime import timedelta
from io import StringIO
from typing import Any
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from test_human_review import NOW, metadata, spec

from adf_api.db import Database
from adf_api.errors import DomainError
from adf_api.human_dispatch import DispatchInput, DispatchResult, PostgresHumanAuthority
from adf_api.human_review import PilotSpec
from adf_api.main import create_app
from adf_api.models import HumanDispatch, HumanPilot


@pytest.fixture
def queue_case(harness: Any) -> Any:
    # Only tests bypass the PG-only constructor; actual SQL/state/router methods run.
    authority = object.__new__(PostgresHumanAuthority)
    authority.engine = harness["db"].engine
    authority._table = HumanPilot.__table__
    clock = [NOW]
    authority.now = lambda: clock[0]
    body = spec()
    authority.create(PilotSpec.model_validate(body))
    return authority, body, clock


def command(
    body: Any, operation: str = "prepare-task", subject: str | None = None
) -> DispatchInput:
    return DispatchInput(
        operation=operation, subject_id=subject or body["tasks"][0]["task_id"]
    )


def test_postgres_constructor_never_accepts_sqlite_or_creates_tables() -> None:
    db = Database("sqlite+pysqlite:///:memory:")
    try:
        with pytest.raises(ValueError, match="POSTGRES_REQUIRED"):
            PostgresHumanAuthority(db)
    finally:
        db.engine.dispose()


def test_dispatch_is_durable_deduplicated_and_opaque(queue_case: Any) -> None:
    ledger, body, _ = queue_case
    first = ledger.enqueue(body["run_id"], command(body))
    assert ledger.enqueue(body["run_id"], command(body))["id"] == first["id"]
    messages = ledger.outbox()["items"]
    assert len(messages) == 1
    assert set(messages[0]) == {"id", "run_id", "protocol"}
    assert "argv" not in str(messages) and "criteria" not in str(messages)
    ledger.delivered(first["id"], "1-0")
    assert ledger.outbox()["items"] == []
    assert ledger.dispatch(first["id"])["status"] == "pending"


def test_enqueue_and_pilot_change_are_one_transaction(
    queue_case: Any, monkeypatch: Any
) -> None:
    ledger, body, _ = queue_case

    def refuse(*_args: Any) -> None:
        raise DomainError("VERSION_CONFLICT", "synthetic conflict")

    monkeypatch.setattr(ledger, "_save", refuse)
    with pytest.raises(DomainError):
        ledger.enqueue(body["run_id"], command(body))
    with ledger.engine.connect() as db:
        assert db.execute(select(HumanDispatch.id)).first() is None


@pytest.mark.parametrize(
    "operation", ["commit-ticket", "prepare-integration", "reconcile-intent"]
)
def test_commands_cannot_skip_review_or_invent_subject(
    queue_case: Any, operation: str
) -> None:
    ledger, body, _ = queue_case
    with pytest.raises(DomainError):
        ledger.enqueue(body["run_id"], command(body, operation, str(uuid4())))


def test_claim_has_one_owner_and_never_renews_on_redelivery(queue_case: Any) -> None:
    ledger, body, clock = queue_case
    job = ledger.enqueue(body["run_id"], command(body))
    owner = str(uuid4())
    first = ledger.claim(job["id"], owner)
    assert first["epoch"] == 1 and first["replayed"] is False
    again = ledger.claim(job["id"], owner)
    assert again["replayed"] is True and again["lease_until"] == first["lease_until"]
    with pytest.raises(DomainError):
        ledger.guard_dispatch(job["id"], str(uuid4()), first["epoch"])
    clock[0] += timedelta(seconds=46)
    with pytest.raises(DomainError):
        ledger.guard_dispatch(job["id"], owner, first["epoch"])
    assert ledger.claim(job["id"], owner)["status"] == "uncertain"


def test_cancelled_pending_dispatch_is_durably_terminal_without_effect(
    queue_case: Any,
) -> None:
    ledger, body, _ = queue_case
    job = ledger.enqueue(body["run_id"], command(body))
    ledger.control(body["run_id"], "cancel")
    claim = ledger.claim(job["id"], str(uuid4()))
    assert claim["status"] == "cancelled"
    assert ledger.dispatch(job["id"])["status"] == "cancelled"


def test_completion_requires_api_persisted_preview_and_closed_result(
    queue_case: Any,
) -> None:
    ledger, body, _ = queue_case
    job = ledger.enqueue(body["run_id"], command(body))
    owner = str(uuid4())
    claim = ledger.claim(job["id"], owner)
    with pytest.raises(ValidationError):
        DispatchResult(status="completed", ticket_id=str(uuid4()), argv=["forbidden"])
    with pytest.raises(DomainError):
        ledger.finish(
            job["id"],
            owner,
            claim["epoch"],
            DispatchResult(status="completed", ticket_id=str(uuid4())),
        )
    ticket = ledger.publish(body["run_id"], metadata(body), job["id"] + ":preview")
    result = DispatchResult(status="completed", ticket_id=ticket["id"])
    assert (
        ledger.finish(job["id"], owner, claim["epoch"], result)["status"] == "completed"
    )
    assert ledger.claim(job["id"], owner)["status"] == "completed"
    assert (
        ledger.finish(job["id"], owner, claim["epoch"], result)["status"] == "completed"
    )


def test_http_queue_routes_keep_existing_auth_scopes(
    queue_case: Any, harness: Any
) -> None:
    ledger, body, _ = queue_case
    path = f"/internal/human-review/{body['run_id']}/dispatches"
    with TestClient(
        create_app(harness["settings"], harness["db"], human_review=ledger)
    ) as client:
        for role in ("worker", "admin"):
            assert (
                client.post(
                    path, headers=harness[role], json=command(body).model_dump()
                ).status_code
                == 401
            )
        response = client.post(
            path, headers=harness["orch"], json=command(body).model_dump()
        )
        assert response.status_code == 200
        job_id = response.json()["id"]
        claim_path = f"/internal/workers/human-review/dispatches/{job_id}/claim"
        assert (
            client.post(
                claim_path, headers=harness["orch"], json={"worker_id": str(uuid4())}
            ).status_code
            == 401
        )
        assert (
            client.post(
                claim_path, headers=harness["worker"], json={"worker_id": str(uuid4())}
            ).status_code
            == 200
        )
    assert (
        harness["client"]
        .post(path, headers=harness["orch"], json=command(body).model_dump())
        .status_code
        == 404
    )


def test_postgres_ddl_row_lock_and_preserving_downgrade_compile_offline() -> None:
    buffer = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    revision = importlib.import_module("adf_api.migrations.versions.0003_human_review")
    assert revision.down_revision == "0002_source_capsules"
    with Operations.context(context):
        revision.upgrade()
        with pytest.raises(RuntimeError, match="retained"):
            revision.downgrade()
    sql = buffer.getvalue()
    assert "runtime.human_pilots" in sql and "runtime.human_dispatches" in sql
    assert all(
        word not in sql for word in ("DROP ", "GRANT ", "ALTER ROLE", "PASSWORD")
    )
    statement = select(HumanPilot.__table__).with_for_update()
    assert "FOR UPDATE" in str(statement.compile(dialect=postgresql.dialect()))


def test_cancelled_claimed_dispatch_retains_single_run_slot(queue_case: Any) -> None:
    ledger, body, _ = queue_case
    job = ledger.enqueue(body["run_id"], command(body))
    owner = str(uuid4())
    ledger.claim(job["id"], owner)
    ledger.control(body["run_id"], "cancel")
    other = {**body, "run_id": str(uuid4())}
    with pytest.raises(DomainError):
        ledger.create(PilotSpec.model_validate(other))
    ledger.finish(
        job["id"],
        owner,
        1,
        DispatchResult(status="uncertain", code="EXECUTION_UNCERTAIN"),
    )
    with pytest.raises(DomainError):
        ledger.create(PilotSpec.model_validate(other))


def test_readonly_reconciliation_lease_survives_run_deadline(queue_case: Any) -> None:
    from test_human_review import decide

    ledger, body, clock = queue_case
    ticket = ledger.publish(body["run_id"], metadata(body), "preview")
    decide(queue_case, ticket)
    lease = ledger.lease(body["run_id"], ticket["id"])
    intent = ledger.begin(body["run_id"], ticket["id"], lease["id"], "intent")
    ledger.control(body["run_id"], "cancel")
    clock[0] += timedelta(hours=2)
    job = ledger.enqueue(
        body["run_id"], command(body, "reconcile-intent", intent["id"])
    )
    owner = str(uuid4())
    claim = ledger.claim(job["id"], owner)
    ledger.guard_dispatch(job["id"], owner, claim["epoch"])


def test_additive_migration_matches_models_and_preserves_existing_rows() -> None:
    from sqlalchemy import inspect, text

    database = Database("sqlite+pysqlite:///:memory:")
    try:
        with database.engine.begin() as db:
            context = MigrationContext.configure(db)
            with Operations.context(context):
                for name in (
                    "0001_control_plane",
                    "0002_source_capsules",
                    "0003_human_review",
                ):
                    importlib.import_module(
                        "adf_api.migrations.versions." + name
                    ).upgrade()
            db.execute(
                text(
                    "INSERT INTO projects(id,revision,created_at,name,repo_path,data) VALUES ('synthetic',1,'2026-01-01','synthetic','/synthetic','{}')"
                )
            )
            assert db.scalar(text("SELECT COUNT(*) FROM projects")) == 1
            for model in (HumanPilot, HumanDispatch):
                assert {
                    row["name"] for row in inspect(db).get_columns(model.__tablename__)
                } == set(model.__table__.columns.keys())
    finally:
        database.engine.dispose()


def test_duplicate_foreign_worker_cannot_revoke_live_owner(queue_case: Any) -> None:
    ledger, body, _ = queue_case
    job = ledger.enqueue(body["run_id"], command(body))
    owner = str(uuid4())
    claim = ledger.claim(job["id"], owner)
    with pytest.raises(DomainError):
        ledger.claim(job["id"], str(uuid4()))
    ledger.guard_dispatch(job["id"], owner, claim["epoch"])
    assert ledger.dispatch(job["id"])["status"] == "claimed"


@pytest.mark.parametrize(
    "change", ["cancel", "pause", "invalidate", "expiry", "supersede"]
)
def test_saved_preparation_result_settles_historical_preview(
    queue_case: Any, tmp_path: Any, change: str
) -> None:
    ledger, body, clock = queue_case
    job = ledger.enqueue(body["run_id"], command(body))
    owner = str(uuid4())
    claim = ledger.claim(job["id"], owner)
    ticket = ledger.publish(body["run_id"], metadata(body), job["id"] + ":preview")
    saved = tmp_path / "result.json"
    saved.write_text(
        DispatchResult(status="completed", ticket_id=ticket["id"]).model_dump_json()
    )
    if change == "expiry":
        clock[0] += timedelta(minutes=31)
    elif change == "supersede":
        ledger.publish(body["run_id"], metadata(body), "replacement-preview")
    else:
        ledger.control(body["run_id"], change)
    before = ledger.view(body["run_id"])
    historical = next(row for row in before["tickets"] if row["id"] == ticket["id"])
    assert historical["state"] == ("expired" if change == "expiry" else "invalidated")
    with pytest.raises(DomainError):
        ledger.lease(body["run_id"], ticket["id"])

    # A restarted authority settles the worker's saved result after its lease expired.
    clock[0] += timedelta(seconds=46)
    restarted = object.__new__(PostgresHumanAuthority)
    restarted.engine, restarted._table, restarted.now = (
        ledger.engine,
        ledger._table,
        ledger.now,
    )
    assert restarted.claim(job["id"], owner)["status"] == "uncertain"
    replay = DispatchResult.model_validate_json(saved.read_text())
    assert (
        restarted.finish(job["id"], owner, claim["epoch"], replay)["status"]
        == "completed"
    )
    assert (
        restarted.finish(job["id"], owner, claim["epoch"], replay)["status"]
        == "completed"
    )
    after = restarted.view(body["run_id"])
    assert after["tickets"] == before["tickets"]
    assert after["current"] == before["current"]
    assert after["leases"] == before["leases"] == {}
    if change == "cancel":
        restarted.create(PilotSpec.model_validate({**body, "run_id": str(uuid4())}))


@pytest.mark.parametrize("mismatch", ["preview-key", "authority-revision"])
def test_preparation_completion_rejects_wrong_persisted_dispatch_binding(
    queue_case: Any, mismatch: str
) -> None:
    ledger, body, _ = queue_case
    job = ledger.enqueue(body["run_id"], command(body))
    owner = str(uuid4())
    claim = ledger.claim(job["id"], owner)
    if mismatch == "authority-revision":
        ledger.control(body["run_id"], "pause")
        ledger.control(body["run_id"], "resume")
    key = "unrelated-preview" if mismatch == "preview-key" else job["id"] + ":preview"
    ticket = ledger.publish(body["run_id"], metadata(body), key)
    with pytest.raises(DomainError):
        ledger.finish(
            job["id"],
            owner,
            claim["epoch"],
            DispatchResult(status="completed", ticket_id=ticket["id"]),
        )
    assert ledger.dispatch(job["id"])["status"] == "claimed"
