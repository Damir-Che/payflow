"""аренда событий outbox и учёт попыток webhook

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-18
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "payments", sa.Column("webhook_attempts", sa.Integer(), server_default=sa.text("0"), nullable=False)
    )
    op.add_column("payments", sa.Column("webhook_last_error", sa.Text(), nullable=True))
    op.create_check_constraint(
        "ck_payments_processed_at_matches_status",
        "payments",
        "(status = 'pending') = (processed_at IS NULL)",
    )

    op.add_column(
        "outbox",
        sa.Column(
            "next_attempt_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
    )
    op.drop_index("ix_outbox_unpublished", table_name="outbox")
    op.create_index(
        "ix_outbox_unpublished",
        "outbox",
        ["next_attempt_at", "id"],
        postgresql_where=sa.text("published_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_unpublished", table_name="outbox")
    op.create_index(
        "ix_outbox_unpublished", "outbox", ["id"], postgresql_where=sa.text("published_at IS NULL")
    )
    op.drop_column("outbox", "next_attempt_at")

    op.drop_constraint("ck_payments_processed_at_matches_status", "payments", type_="check")
    op.drop_column("payments", "webhook_last_error")
    op.drop_column("payments", "webhook_attempts")
