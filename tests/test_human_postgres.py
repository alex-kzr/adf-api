"""Gated real PostgreSQL races; never run without an explicit dedicated test URL."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, text
from sqlalchemy.engine import make_url
from test_human_review import NOW, decide, metadata, spec

from adf_api.db import Database
from adf_api.errors import DomainError
from adf_api.human_dispatch import DispatchInput, PostgresHumanAuthority
from adf_api.human_review import PilotSpec
from adf_api.models import HumanDispatch, HumanPilot

pytestmark = pytest.mark.skipif(
    not os.getenv("ADF_OFFLINE_TEST_DATABASE_URL"),
    reason="Explicit migrated dedicated PostgreSQL test database required",
)


@pytest.fixture
def pg_human() -> Any:
    url = os.environ["ADF_OFFLINE_TEST_DATABASE_URL"]
    parsed = make_url(url)
    if parsed.get_backend_name() != "postgresql" or not (
        parsed.database or ""
    ).startswith("adf_api_test"):
        raise RuntimeError("Dedicated adf_api_test namespace required")
    database = Database(url)
    owned = []
    try:
        with database.engine.connect() as db:
            assert (
                db.scalar(text("SELECT version_num FROM alembic_version"))
                == "0003_human_review"
            )
        authority = PostgresHumanAuthority(database, now=lambda: NOW)
        yield authority, owned
    finally:
        # Only UUIDs created by this fixture; no production or unowned rows.
        if owned:
            with database.engine.begin() as db:
                db.execute(delete(HumanDispatch).where(HumanDispatch.run_id.in_(owned)))
                db.execute(delete(HumanPilot).where(HumanPilot.id.in_(owned)))
        database.engine.dispose()


def test_real_pg_single_active_slot_race(pg_human: Any) -> None:
    authority, owned = pg_human
    bodies = [spec(), spec()]
    owned.extend(body["run_id"] for body in bodies)
    barrier = Barrier(2)

    def before(
        _connection: Any,
        _cursor: Any,
        statement: str,
        _parameters: Any,
        _context: Any,
        _many: Any,
    ) -> None:
        if "INSERT INTO runtime.human_pilots" in statement:
            barrier.wait(timeout=10)

    event.listen(authority.engine, "before_cursor_execute", before)

    def create(body: Any) -> str:
        try:
            authority.create(PilotSpec.model_validate(body))
            return "created"
        except DomainError as error:
            return error.code

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(create, bodies))
    finally:
        event.remove(authority.engine, "before_cursor_execute", before)
    assert sorted(outcomes) == ["HUMAN_PILOT_BUSY", "created"]


def test_real_pg_claim_race_keeps_exactly_one_live_owner(pg_human: Any) -> None:
    authority, owned = pg_human
    body = spec()
    owned.append(body["run_id"])
    authority.create(PilotSpec.model_validate(body))
    job = authority.enqueue(
        body["run_id"],
        DispatchInput(operation="prepare-task", subject_id=body["tasks"][0]["task_id"]),
    )
    barrier = Barrier(2)

    def claim(owner: str) -> Any:
        barrier.wait(timeout=10)
        try:
            return authority.claim(job["id"], owner)
        except DomainError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, [str(uuid4()), str(uuid4())]))
    winners = [item for item in results if item is not None]
    assert len(winners) == 1 and winners[0]["replayed"] is False
    authority.guard_dispatch(job["id"], winners[0]["worker_id"], winners[0]["epoch"])


def test_real_pg_control_decision_race_cannot_issue_effect_lease(pg_human: Any) -> None:
    authority, owned = pg_human
    body = spec()
    owned.append(body["run_id"])
    authority.create(PilotSpec.model_validate(body))
    ticket = authority.publish(body["run_id"], metadata(body), "preview")
    barrier = Barrier(2)

    def act(kind: str) -> None:
        barrier.wait(timeout=10)
        try:
            if kind == "cancel":
                authority.control(body["run_id"], "cancel")
            else:
                decide((authority, body, [NOW]), ticket)
        except DomainError:
            pass

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(act, ["approve", "cancel"]))
    assert authority.view(body["run_id"])["status"] == "cancelled"
    with pytest.raises(DomainError):
        authority.lease(body["run_id"], ticket["id"])
