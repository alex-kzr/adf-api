"""Fail-closed policy for a dedicated mock-only project's unclaimed execution."""

from typing import Any

from .errors import DomainError
from .models import Audit


def recover_created(session: Any, settings: Any, run: Any, execution: Any, worker: Any,
                    outbox: Any, project_id: str, dispatch_id: str, emit: Any) -> dict[str, Any]:
    if (not settings.mock_recovery_project_id or settings.mock_recovery_project_id != project_id
            or settings.worker_project_ids != (project_id,) or run.project_id != project_id
            or worker.project_ids != [project_id] or worker.capabilities.get("mock_only") is not True
            or execution.request.get("project", {}).get("allowed_root") not in worker.allowed_roots
            or execution.request.get("project", {}).get("allowed_root") not in settings.allowed_roots
            or execution.request.get("review_protocol", "legacy-v1") != "legacy-v1"
            or run.snapshot.get("review_protocol", "legacy-v1") != "legacy-v1"
            or outbox.id != dispatch_id or outbox.execution_id != execution.id
            or outbox.data != {"execution_id": execution.id, "dispatch_id": dispatch_id}):
        raise DomainError("MOCK_RECOVERY_SCOPE_DENIED", "Mock recovery scope or dispatch is invalid.", 403)
    if execution.status == "created":
        if (execution.worker_id is not None or execution.epoch != 0 or execution.lease_expires_at is not None
                or execution.process_identity or execution.result):
            raise DomainError("EXECUTION_UNCERTAIN", "Unclaimed execution has conflicting process evidence.")
        execution.status = "failed"
        execution.result = {"error_code": "MOCK_CLAIM_ABANDONED"}
        execution.revision += 1
        session.add(Audit(actor=worker.id, action="execution.mock_claim_abandoned", resource_id=execution.id,
                          payload={"dispatch_id": dispatch_id, "project_id": project_id}))
        emit(session, run, "execution.failed", {"execution_id": execution.id, "error_code": "MOCK_CLAIM_ABANDONED"})
    elif execution.status not in {"failed", "succeeded", "cancelled"}:
        raise DomainError("EXECUTION_UNCERTAIN", "An existing lease cannot be closed by mock recovery.")
    return {"persisted": True, "terminal": True, "execution_id": execution.id,
            "project_id": project_id, "dispatch_id": dispatch_id, "status": execution.status}
