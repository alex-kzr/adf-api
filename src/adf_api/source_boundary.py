"""Closed source-mode public outputs and an unconditional native M2 refusal."""

import re
from typing import Any
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.orm import Session

from .errors import DomainError
from .models import Execution, Node, Run
from .schemas import CapsuleMetadata

PROTOCOL = "source-capsule-v1"
ERROR_CODES = frozenset(
    {
        "REVIEW_CAPABILITY_UNVERIFIED",
        "REVIEW_PROTOCOL_UNSUPPORTED",
        "REVIEW_REQUIRED",
        "SOURCE_CAPSULE_INVALID",
        "SOURCE_CAPSULE_PRIVATE",
        "SOURCE_CAPSULE_OVERSIZE",
        "SOURCE_CAPSULE_KNOWN_SECRET",
        "SOURCE_CAPSULE_TAMPERED",
        "SOURCE_CAPSULE_CHANGED",
        "TEST_REQUIRED",
        "TEST_FAILED",
        "CHECK_FAILED",
        "CANCEL_REQUESTED",
        "SUPERVISOR_FAILED",
        "EXECUTION_UNCERTAIN",
        "LEASE_LOST",
        "LEASE_STALE",
        "GIT_TIMEOUT",
        "EXECUTION_TIMEOUT",
        "REVIEW_OUTPUT_BLOCKED",
        "CAPABILITY_UNSUPPORTED",
        "PERMISSION_DENIED",
        "INVALID_REQUEST",
        "QUOTA_EXCEEDED",
        "SECRET_DETECTED",
        "IDEMPOTENCY_CONFLICT",
        "UNSUPPORTED_RUNTIME",
        "VERSION_CONFLICT",
        "INVALID_PATH",
        "RUN_CANCELLED",
        "LEASE_EXPIRED",
        "SUPERVISOR_RECONCILED",
        "SOURCE_GRANT_TIMEOUT",
        "SOURCE_GRANT_EXPIRED",
        "SOURCE_GRANT_REVOKED",
        "SOURCE_GRANT_INVALID",
        "SOURCE_GRANT_MISSING",
        "REVIEW_CAPSULE_INVALID",
        "WORKFLOW_FAILED",
        "DEPENDENCY_FAILED",
        "CANCEL_BEFORE_CLAIM",
        "SNAPSHOT_STALE",
        "GRANT_REQUIRED",
        "GRANT_EXPIRED",
        "GRANT_REVOKED",
    }
)
STATUSES = frozenset(
    {
        "queued",
        "running",
        "paused",
        "completed",
        "failed",
        "cancelled",
        "uncertain",
        "created",
        "leased",
        "pending",
        "ready",
        "dispatched",
        "waiting_approval",
        "retry_wait",
        "succeeded",
        "skipped",
        "passed",
        "timeout",
        "needs_resolution",
    }
)
EVENT_TYPES = frozenset(
    {
        "run.status_changed",
        "run.control_requested",
        "node.status_changed",
        "execution.created",
        "execution.leased",
        "execution.cancelled",
        "execution.failed",
        "execution.succeeded",
        "execution.uncertain",
        "execution.reconciled",
        "approval.requested",
        "approval.decided",
    }
)


def source_mode(run: Run) -> bool:
    protocol = run.snapshot.get("review_protocol", "legacy-v1")
    return isinstance(protocol, str) and protocol == PROTOCOL


def deny_native(run: Run, operation: str, provider: Any = None) -> None:
    if source_mode(run) and (
        operation in {"review", "git_commit", "integrate"}
        or (operation in {"planner", "agent_task"} and provider != "mock")
    ):
        raise DomainError(
            "REVIEW_CAPABILITY_UNVERIFIED",
            "The pinned native route lacks verified capsule-only delivery and privacy.",
            403,
        )


def blocked() -> DomainError:
    return DomainError(
        "REVIEW_OUTPUT_BLOCKED",
        "Source-mode output must match the closed coded contract.",
        403,
    )


def opaque(value: Any) -> bool:
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except ValueError:
        return False


def essential(
    payload: Any,
    execution: Execution | None = None,
    *,
    writing_node_id: str | None = None,
    node_controls: frozenset[str] = frozenset(),
    node_error_codes: frozenset[str] = frozenset(),
    depth: int = 0,
) -> dict[str, Any]:
    if not isinstance(payload, dict) or depth > 4:
        raise blocked()
    result: dict[str, Any] = {}
    for key, value in payload.items():
        if key in {
            "execution_id",
            "capsule_id",
            "target_execution_id",
            "worktree_key",
            "approval_id",
            "run_id",
            "task_id",
        }:
            valid = opaque(value)
            if execution is not None:
                bindings = {
                    "execution_id": execution.id,
                    "run_id": execution.run_id,
                    "task_id": execution.request.get("task_id"),
                    "target_execution_id": execution.request.get("target_execution_id"),
                }
                if key in bindings:
                    valid = valid and value == bindings[key]
        elif key == "writing_node_id":
            # The node route also binds this request value to the target execution
            # and its agent_task node in the immutable workflow snapshot.
            valid = (
                execution is not None
                and isinstance(value, str)
                and value == writing_node_id
                and value == execution.request.get("writing_node_id")
            )
        elif key == "selected_port":
            valid = (
                depth == 0
                and execution is None
                and key in node_controls
                and isinstance(value, str)
                and value in {"true", "false"}
            )
        elif key == "selected":
            valid = (
                depth == 0
                and execution is None
                and key in node_controls
                and value is False
            )
        elif key in {
            "tree_sha",
            "base_sha",
            "base_tree_sha",
            "root_base_sha",
            "commit_sha",
        }:
            valid = (
                isinstance(value, str)
                and re.fullmatch(r"[0-9a-f]{40}", value) is not None
            )
        elif key in {"diff_sha256", "snapshot_hash", "capsule_sha256"}:
            valid = (
                isinstance(value, str)
                and re.fullmatch(r"[0-9a-f]{64}", value) is not None
            )
        elif key in {"error_code", "reason"}:
            valid = isinstance(value, str) and (
                value in ERROR_CODES
                or (
                    key == "error_code"
                    and depth == 0
                    and execution is None
                    and value in node_error_codes
                )
            )
        elif key in {"status", "integration_status"}:
            valid = isinstance(value, str) and value in STATUSES
        elif key in {"process_stopped", "child_group_stopped"}:
            valid = type(value) is bool
        elif key in {"epoch", "attempt"}:
            valid = type(value) is int and 0 <= value <= 1000000
            if key == "attempt" and execution is not None:
                valid = valid and value == execution.attempt
        elif key == "capsule":
            if execution is not None and execution.operation != "prepare_review":
                raise blocked()
            try:
                value = CapsuleMetadata.model_validate(value).model_dump()
            except ValidationError as exc:
                raise blocked() from exc
            valid = True
        elif key in {"result", "preparation"}:
            value = essential(
                value, execution, writing_node_id=writing_node_id, depth=depth + 1
            )
            valid = True
        elif key == "test_results":
            if not isinstance(value, list) or len(value) > 20 or execution is None:
                raise blocked()
            allowed = set(execution.request.get("check_ids", []))
            projected = []
            for check in value:
                if (
                    not isinstance(check, dict)
                    or set(check) != {"check_id", "status", "exit_code", "tree_sha"}
                    or not isinstance(check.get("check_id"), str)
                    or check.get("check_id") not in allowed
                    or not isinstance(check.get("status"), str)
                    or check.get("status")
                    not in {"passed", "failed", "timeout", "cancelled"}
                    or type(check.get("exit_code")) is not int
                    or not -255 <= check["exit_code"] <= 255
                    or not isinstance(check.get("tree_sha"), str)
                    or not re.fullmatch(r"[0-9a-f]{40}", check["tree_sha"])
                ):
                    raise blocked()
                projected.append(check)
            value, valid = projected, True
        else:
            raise blocked()
        if not valid:
            raise blocked()
        result[key] = value
    return result


def node_result(
    session: Session,
    run: Run,
    node_id: str,
    attempt: int,
    status: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Validate node outputs using only the immutable graph and execution ledger."""
    graph = run.snapshot.get("graph_json") or {}
    graph_nodes = {node["id"]: node for node in graph.get("nodes", [])}
    definition = graph_nodes.get(node_id)
    node_controls: frozenset[str] = frozenset()
    if definition is not None and payload.get("status") == status:
        if definition["type"] == "condition" and status == "succeeded":
            ports = {
                edge.get("source_port")
                for edge in graph.get("edges", [])
                if edge.get("source") == node_id
            }
            if ports == {"true", "false"}:
                node_controls = frozenset({"selected_port"})
        elif (
            status == "skipped"
            and definition["type"] != "start"
            and any(edge.get("target") == node_id for edge in graph.get("edges", []))
        ):
            node_controls = frozenset({"selected"})
    node_error_codes: frozenset[str] = frozenset()
    if (
        definition is not None
        and definition["type"] not in {"start", "condition", "end"}
        and status == "failed"
        and payload.get("status") == status
    ):
        parents = {
            edge["source"]
            for edge in graph.get("edges", [])
            if edge.get("target") == node_id
        }
        failed_parent = session.scalar(
            select(Node).where(
                Node.run_id == run.id,
                Node.node_id.in_(parents),
                Node.status.in_({"failed", "cancelled"}),
            )
        )
        if failed_parent is not None:
            node_error_codes = frozenset({"PREDECESSOR_FAILED"})
        if definition["type"] == "approval":
            node_error_codes |= frozenset({"APPROVAL_REJECTED", "APPROVAL_EXPIRED"})
    execution = None
    writing_node = None
    if "execution_id" in payload:
        execution_id = payload["execution_id"]
        if not isinstance(execution_id, str):
            raise blocked()
        execution = session.get(Execution, execution_id)
        if (
            execution is None
            or execution.run_id != run.id
            or execution.node_id != node_id
            or execution.attempt != attempt
            or (status == "succeeded" and execution.status != "succeeded")
        ):
            raise blocked()
        if definition is not None and execution.operation != (
            "prepare_review" if definition["type"] == "review" else definition["type"]
        ):
            raise blocked()
        if execution.request.get("target_execution_id"):
            target = session.get(Execution, execution.request["target_execution_id"])
            writing_node = execution.request.get("writing_node_id")
            if (
                target is None
                or target.run_id != run.id
                or target.status != "succeeded"
                or target.operation != "agent_task"
                or not isinstance(writing_node, str)
                or writing_node != target.node_id
                or graph_nodes.get(writing_node, {}).get("type") != "agent_task"
            ):
                raise blocked()
    return essential(
        payload,
        execution,
        writing_node_id=writing_node,
        node_controls=node_controls,
        node_error_codes=node_error_codes,
    )


def public_node_result(session: Session, run: Run, node: Node) -> dict[str, Any]:
    try:
        return node_result(
            session, run, node.node_id, node.attempt, node.status, node.result
        )
    except DomainError:
        return {"error_code": "REVIEW_OUTPUT_BLOCKED"}


def public_result(
    payload: dict[str, Any], execution: Execution | None = None
) -> dict[str, Any]:
    try:
        return essential(payload, execution)
    except DomainError:
        return {"error_code": "REVIEW_OUTPUT_BLOCKED"}


def proof(payload: dict[str, Any]) -> dict[str, Any]:
    if not {"journal_id", "pid", "pgid", "start_ticks", "session_id"} <= payload.keys():
        raise blocked()
    for key, value in payload.items():
        if key == "journal_id":
            valid = opaque(value)
        elif key in {"pid", "pgid", "start_ticks", "session_id"}:
            valid = type(value) is int and 1 <= value <= 2**63 - 1
        elif key in {"worktree_lock_reacquired", "child_group_stopped"}:
            valid = type(value) is bool
        else:
            raise blocked()
        if not valid:
            raise blocked()
    return payload


def event_payload(kind: str, payload: dict[str, Any]) -> dict[str, Any]:
    if kind not in EVENT_TYPES:
        raise blocked()
    result = {}
    for key, value in payload.items():
        if key in {"node_id", "worker_id"} or value is None:
            continue
        if key == "action":
            if not isinstance(value, str) or value not in {
                "pause",
                "resume",
                "cancel",
                "execute_plan",
                "execute",
                "integration_resolution",
            }:
                raise blocked()
            result[key] = value
        elif key == "decision":
            if not isinstance(value, str) or value not in {"approve", "reject"}:
                raise blocked()
            result[key] = value
        elif key == "operation":
            if not isinstance(value, str) or value not in {
                "agent_task",
                "planner",
                "repo_inspect",
                "test",
                "prepare_review",
                "review",
                "git_commit",
                "integrate",
            }:
                raise blocked()
            result[key] = value
        elif key == "reason" and (
            not isinstance(value, str) or value not in ERROR_CODES
        ):
            continue
        else:
            result.update(essential({key: value}))
    return result
