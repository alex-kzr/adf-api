"""Add opaque source capsule consent records; retain them during rollback."""

import sqlalchemy as sa
from alembic import op

revision = "0002_source_capsules"
down_revision = "0001_control_plane"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "review_capsules",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.String(40), nullable=False),
        sa.Column(
            "run_id", sa.String(36), sa.ForeignKey("runtime.runs.id"), nullable=False
        ),
        sa.Column(
            "preparation_execution_id",
            sa.String(36),
            sa.ForeignKey("runtime.executions.id"),
            nullable=False,
            unique=True,
        ),
        sa.Column(
            "target_execution_id",
            sa.String(36),
            sa.ForeignKey("runtime.executions.id"),
            nullable=False,
        ),
        sa.Column("data", sa.JSON(), nullable=False),
        sa.Column("snapshot_hash", sa.String(64), nullable=False),
        sa.Column("binding_hash", sa.String(64), nullable=False),
        schema="runtime",
    )
    op.create_index(
        "ix_runtime_review_capsules_run_id",
        "review_capsules",
        ["run_id"],
        schema="runtime",
    )
    op.create_table(
        "source_disclosure_grants",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.String(40), nullable=False),
        sa.Column(
            "capsule_id",
            sa.String(36),
            sa.ForeignKey("runtime.review_capsules.id"),
            nullable=False,
            unique=True,
        ),
        sa.Column("snapshot_hash", sa.String(64), nullable=False),
        sa.Column("snapshot", sa.JSON(), nullable=False),
        sa.Column("expires_at", sa.String(40), nullable=False),
        sa.Column("revoked_at", sa.String(40), nullable=True),
        sa.Column("invalidated_at", sa.String(40), nullable=True),
        schema="control",
    )

    if op.get_bind().dialect.name == "postgresql":
        op.execute(
            "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'adf_api') THEN GRANT SELECT, INSERT, UPDATE ON runtime.review_capsules, control.source_disclosure_grants TO adf_api; END IF; END $$"
        )


def downgrade() -> None:
    raise RuntimeError(
        "Source consent evidence is retained; use a stopped compatible rollback."
    )
