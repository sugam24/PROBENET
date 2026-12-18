"""Add Kafka quarantine and historical delivery receipts."""

import sqlalchemy as sa
from alembic import op

revision = "60d331a6e2bc"
down_revision = "7c41ad6f82be"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("raw_results", sa.Column("kafka_delivery_id", sa.Uuid()))
    op.create_table(
        "kafka_quarantine",
        sa.Column("topic", sa.Text(), primary_key=True),
        sa.Column("partition_id", sa.Integer(), primary_key=True),
        sa.Column("message_offset", sa.BigInteger(), primary_key=True),
        sa.Column("payload_hash", sa.String(64), primary_key=True),
        sa.Column("payload", sa.LargeBinary(), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )
    op.create_index("ix_kafka_quarantine_age", "kafka_quarantine", ["recorded_at"])
    op.create_table(
        "kafka_backfill_receipts",
        sa.Column("delivery_id", sa.Uuid(), primary_key=True),
        sa.Column("outcome", sa.String(12), nullable=False),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "outcome IN ('inserted', 'duplicate', 'conflict', 'rejected')",
            name="ck_kafka_receipt_outcome",
        ),
    )
    op.create_index("ix_kafka_receipt_age", "kafka_backfill_receipts", ["recorded_at"])


def downgrade() -> None:
    op.drop_table("kafka_backfill_receipts")
    op.drop_table("kafka_quarantine")
    op.drop_column("raw_results", "kafka_delivery_id")
