"""Exercise the source route with fake transaction records and no server or database."""

import asyncio
import sys
import types
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest

from adf_api.config import Settings
from adf_api.errors import DomainError
from adf_api.main import create_app, is_worker_route
from adf_api.models import Execution, Outbox, Worker
from adf_api.routes_worker import build_router
from adf_api.schemas import MockClaimRecoveryInput

EXECUTION = "11111111-1111-4111-8111-111111111111"
PROJECT = "22222222-2222-4222-8222-222222222222"
DISPATCH = "33333333-3333-4333-8333-333333333333"


@pytest.fixture
def harness(monkeypatch):
    run = SimpleNamespace(id="synthetic-run", project_id=PROJECT, snapshot={})
    execution = SimpleNamespace(id=EXECUTION, run_id=run.id, status="created", worker_id=None,
                                epoch=0, lease_expires_at=None, process_identity={}, revision=1, result={},
                                request={"project": {"allowed_root": "/synthetic"}})
    worker = SimpleNamespace(id="synthetic-worker", project_ids=[PROJECT],
                             capabilities={"mock_only": True}, allowed_roots=["/synthetic"])
    outbox = SimpleNamespace(id=DISPATCH, execution_id=EXECUTION,
                             data={"execution_id": EXECUTION, "dispatch_id": DISPATCH})
    session = SimpleNamespace(added=[])
    session.add = session.added.append
    locks = []

    class FakeDatabase:
        fail_commit = False

        @contextmanager
        def transaction(self):
            before = dict(vars(execution))
            audit_count, event_count = len(session.added), len(events)
            try:
                yield session
                if self.fail_commit:
                    raise OSError("synthetic commit failure")
            except Exception:
                vars(execution).clear()
                vars(execution).update(before)
                del session.added[audit_count:]
                del events[event_count:]
                raise

    def get(_session, model, _identifier, *, lock=False):
        if model is Execution:
            locks.append(lock)
            return execution
        return {Worker: worker, Outbox: outbox}[model]

    monkeypatch.setattr("adf_api.routes_worker.get", get)
    monkeypatch.setattr("adf_api.routes_worker.lock_run", lambda *_args: run)
    events = []
    monkeypatch.setattr("adf_api.routes_worker.emit", lambda *_args: events.append(_args[2:]))
    settings = Settings(allowed_roots=("/synthetic",), worker_project_ids=(PROJECT,), mock_recovery_project_id=PROJECT)
    database = FakeDatabase()
    router = build_router(database, settings)
    endpoint = next(route.endpoint for route in router.routes if route.path.endswith("/recover-mock-claim"))
    claim = next(route.endpoint for route in router.routes if route.path.endswith("/claim"))
    body = MockClaimRecoveryInput(worker_id=worker.id, project_id=PROJECT, dispatch_id=DISPATCH)
    return SimpleNamespace(call=lambda: endpoint(EXECUTION, body), execution=execution, worker=worker,
                           outbox=outbox, run=run, locks=locks, events=events, session=session, settings=settings,
                           claim=lambda: claim(EXECUTION, {"worker_id": worker.id}), database=database)


def test_unclaimed_recovery_uses_execution_lock_and_is_idempotent(harness):
    first = harness.call()
    second = harness.call()
    assert first == second == {"persisted": True, "terminal": True, "execution_id": EXECUTION,
                               "project_id": PROJECT, "dispatch_id": DISPATCH, "status": "failed"}
    assert harness.execution.result == {"error_code": "MOCK_CLAIM_ABANDONED"}
    assert harness.execution.revision == 2
    assert harness.locks == [False, True, False, True]
    assert len(harness.events) == len(harness.session.added) == 1


@pytest.mark.parametrize("status", ["leased", "running", "uncertain"])
def test_claimed_execution_is_never_closed(harness, status):
    harness.execution.status = status
    with pytest.raises(DomainError) as exc:
        harness.call()
    assert exc.value.code == "EXECUTION_UNCERTAIN"
    assert harness.execution.status == status and not harness.session.added


@pytest.mark.parametrize("field", ["project", "worker", "capability", "root", "dispatch", "protocol", "process", "epoch", "owner", "lease", "result"])
def test_scope_and_process_evidence_fail_closed(harness, field):
    if field == "project":
        harness.run.project_id = "foreign"
    elif field == "worker":
        harness.worker.project_ids = []
    elif field == "capability":
        harness.worker.capabilities = {}
    elif field == "root":
        harness.worker.allowed_roots = []
    elif field == "dispatch":
        harness.outbox.data = {"execution_id": EXECUTION, "dispatch_id": "foreign"}
    elif field == "protocol":
        harness.run.snapshot = {"review_protocol": "source-capsule-v1"}
    elif field == "process":
        harness.execution.process_identity = {"pid": 123}
    elif field == "epoch":
        harness.execution.epoch = 1
    elif field == "owner":
        harness.execution.worker_id = "foreign"
    elif field == "lease":
        harness.execution.lease_expires_at = "synthetic"
    else:
        harness.execution.result = {"error_code": "UNKNOWN"}
    with pytest.raises(DomainError):
        harness.call()
    assert harness.execution.status == "created" and not harness.session.added


@pytest.mark.parametrize("setting", ["mock_recovery_project_id", "worker_project_ids"])
def test_recovery_is_disabled_without_both_explicit_scopes(harness, setting):
    object.__setattr__(harness.settings, setting, None if setting == "mock_recovery_project_id" else ())
    with pytest.raises(DomainError):
        harness.call()
    assert harness.execution.status == "created"


def test_terminal_execution_is_observed_without_mutation(harness):
    harness.execution.status = "succeeded"
    assert harness.call()["status"] == "succeeded"
    assert not harness.session.added and not harness.events


def test_closure_before_claim_prevents_a_new_lease(harness):
    harness.call()
    reply = harness.claim()
    assert reply["terminal"] is True and reply["status"] == "failed"
    assert harness.execution.epoch == 0 and harness.execution.worker_id is None


def test_recovery_route_uses_worker_auth_scope():
    assert is_worker_route(f"/internal/executions/{EXECUTION}/recover-mock-claim") is True
    assert is_worker_route(f"/internal/executions/{EXECUTION}/other") is False


def test_failed_fake_commit_returns_no_terminal_and_can_retry(harness):
    harness.database.fail_commit = True
    with pytest.raises(OSError, match="synthetic commit failure"):
        harness.call()
    assert harness.execution.status == "created" and harness.execution.result == {}
    assert not harness.session.added and not harness.events
    harness.database.fail_commit = False
    assert harness.call()["status"] == "failed"
    assert len(harness.session.added) == len(harness.events) == 1


@pytest.mark.parametrize("enabled", [False, True])
def test_in_process_auth_and_default_off_gate(harness, enabled):
    settings = replace(harness.settings, admin_token="synthetic-admin", worker_token="synthetic-worker",
                       orchestrator_token="synthetic-orchestrator",
                       mock_recovery_project_id=PROJECT if enabled else None)
    app = create_app(settings=settings, database=harness.database)
    body = {"worker_id": harness.worker.id, "project_id": PROJECT, "dispatch_id": DISPATCH}

    async def calls():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://synthetic.invalid") as client:
            path = f"/internal/executions/{EXECUTION}/recover-mock-claim"
            for token in (None, "synthetic-admin", "synthetic-orchestrator"):
                headers = {"Authorization": f"Bearer {token}"} if token else {}
                response = await client.post(path, headers=headers, json=body)
                assert response.status_code == 401
                assert harness.execution.status == "created"
            response = await client.post(path, headers={"Authorization": "Bearer synthetic-worker"}, json=body)
            assert response.status_code == (200 if enabled else 403)
            assert harness.execution.status == ("failed" if enabled else "created")
    asyncio.run(calls())


@pytest.mark.parametrize("already_leased", [False, True])
def test_worker_to_api_recovery_with_fake_transaction_and_queue(harness, monkeypatch, already_leased):
    redis_module = types.ModuleType("redis")
    redis_module.RedisError = type("RedisError", (Exception,), {})
    redis_module.ResponseError = type("ResponseError", (Exception,), {})
    monkeypatch.setitem(sys.modules, "redis", redis_module)
    monkeypatch.syspath_prepend("services/runtime-worker/src")
    from adf_runtime_worker.models import WorkerError
    from adf_runtime_worker.service import WorkerService

    class MemoryJournal:
        def __init__(self):
            self.data = {}
        def read(self):
            return dict(self.data)
        def update(self, **fields):
            self.data.update(fields)

    service = object.__new__(WorkerService)
    service.worker_id = harness.worker.id
    service.recovery_only = False
    service.config = {"mock_only": True, "mock_project_id": PROJECT}
    service._active = lambda: []
    service.executor = MagicMock()
    journal = MemoryJournal()
    service.executor.workspaces.journal_for.return_value = journal
    service.api = MagicMock()
    service.api.claim.side_effect = WorkerError("BACKEND_UNAVAILABLE", "synthetic lost response")
    def recovery(_execution, _project, _dispatch):
        try:
            return harness.call()
        except DomainError as error:
            raise WorkerError(error.code, "synthetic API refusal") from error
    service.api.recover_mock_claim.side_effect = recovery
    service.redis = MagicMock()
    monkeypatch.setattr("adf_runtime_worker.service.subprocess.Popen", lambda *_args, **_kwargs: pytest.fail("supervisor spawned"))
    fields = {"execution_id": EXECUTION, "dispatch_id": DISPATCH}
    with pytest.raises(WorkerError):
        service._delivery("synthetic-message", fields)
    if already_leased:
        harness.execution.status = "leased"
        with pytest.raises(WorkerError, match="refusal"):
            service._delivery("synthetic-message", fields)
        assert journal.data["mock_claim_pending"] is True
        service.redis.xack.assert_not_called()
    else:
        service._delivery("synthetic-message", fields)
        assert harness.execution.status == "failed" and journal.data["mock_claim_terminal"] is True
        service.redis.xack.assert_called_once()
    assert service.api.claim.call_count == 1
