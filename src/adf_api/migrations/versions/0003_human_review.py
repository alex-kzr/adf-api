"""Add durable human authority/outbox; retain evidence and change no authorization."""

import sqlalchemy as sa
from alembic import op

revision = "0003_human_review"
down_revision = "0002_source_capsules"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "human_pilots",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.String(40), nullable=False),
        sa.Column("active_slot", sa.String(32), unique=True, nullable=True),
        sa.Column("state", sa.JSON(), nullable=False),
        schema="runtime",
    )
    op.create_table(
        "human_dispatches",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.String(40), nullable=False),
        sa.Column(
            "run_id",
            sa.String(36),
            sa.ForeignKey("runtime.human_pilots.id"),
            nullable=False,
        ),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("subject_id", sa.String(36), nullable=False),
        sa.Column("command_hash", sa.String(64), nullable=False),
        sa.Column("authority_revision", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("epoch", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.String(36), nullable=True),
        sa.Column("lease_until", sa.String(40), nullable=True),
        sa.Column("stream_id", sa.String(64), nullable=True),
        sa.Column("result", sa.JSON(), nullable=True),
        sa.UniqueConstraint("run_id", "command_hash"),
        schema="runtime",
    )
    op.create_index(
        "ix_runtime_human_dispatches_run_id",
        "human_dispatches",
        ["run_id"],
        schema="runtime",
    )


def downgrade() -> None:
    raise RuntimeError(
        "Human authority/effect evidence is retained; use a stopped compatible rollback."
    )
