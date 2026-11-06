"""Conservatively fence known control-plane idempotency scopes."""

import re
from typing import Literal
from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field

from .db import Database
from .errors import DomainError
from .ledger import fence_idempotency


class FenceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    method: Literal["POST", "PATCH"]
    path: str = Field(max_length=256)
    key: str = Field(min_length=1, max_length=128)


def ledger_scope(method: str, path: str) -> str:
    """Map only known routes whose server handlers use the idempotency ledger."""
    kinds = "projects|tasks|agents|workflows|skills|tools|mcp-servers|policies"
    if method == "POST" and re.fullmatch(rf"/api/(?:{kinds}|runs)", path):
        return "admin:" + path
    match = re.fullmatch(r"/api/executions/([^/]+)/acknowledge-unknown-git", path)
    if method == "POST" and match:
        raw_id = match.group(1)
        try:
            canonical = str(UUID(raw_id))
        except ValueError:
            canonical = ""
        if raw_id != canonical:
            raise DomainError("UNSUPPORTED_RECONCILIATION", "A canonical ID is required.", 422)
        return "admin:" + path
    match = re.fullmatch(
        r"/api/(tasks|runs|approvals)/([^/]+)/(decompose|pause|resume|cancel|resolution|decision|plan)",
        path,
    )
    if match:
        resource, raw_id, action = match.groups()
        try:
            canonical = str(UUID(raw_id))
        except ValueError:
            canonical = ""
        if raw_id != canonical:
            raise DomainError(
                "UNSUPPORTED_RECONCILIATION", "A canonical ID is required.", 422
            )
        if (
            (method == "POST" and resource == "tasks" and action == "decompose")
            or (
                method == "POST"
                and resource == "runs"
                and action in {"pause", "resume", "cancel", "resolution"}
            )
            or (method == "PATCH" and resource == "runs" and action == "plan")
        ):
            return "admin:" + path
        if method == "POST" and resource == "approvals" and action == "decision":
            return "admin:/api/approvals/" + raw_id
    raise DomainError(
        "UNSUPPORTED_RECONCILIATION", "This command cannot be fenced.", 422
    )


def build_router(database: Database) -> APIRouter:
    router = APIRouter(prefix="/api/idempotency")

    @router.post("/fence")
    def fence(body: FenceRequest) -> dict[str, str]:
        scope = ledger_scope(body.method, body.path)
        with database.transaction() as session:
            status = fence_idempotency(session, body.key, scope)
        # Return only after the transaction context has committed.
        return {"status": status}

    return router
