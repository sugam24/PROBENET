"""Add historical import evidence, provenance, and suspected stream gaps."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "7c41ad6f82be"
down_revision = "631782acbd6e"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "collection_gaps",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("measurement_id", sa.BigInteger(), nullable=False),
        sa.Column("start_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("stop_utc", sa.DateTime(timezone=True)),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("checked_at", sa.DateTime(timezone=True)),
        sa.Column("report", postgresql.JSONB()),
        sa.CheckConstraint("start_utc < stop_utc", name="ck_collection_gap_order"),
    )
    op.create_index(
        "uq_open_collection_gap",
        "collection_gaps",
        ["measurement_id"],
        unique=True,
        postgresql_where=sa.text("stop_utc IS NULL"),
    )
    op.create_index(
        "ix_collection_gaps_measurement",
        "collection_gaps",
        ["measurement_id", "id"],
    )
    op.add_column(
        "backfill_interval_manifest", sa.Column("evidence", postgresql.JSONB())
    )
    op.add_column(
        "backfill_interval_manifest",
        sa.Column("gap_id", sa.BigInteger(), sa.ForeignKey("collection_gaps.id")),
    )
    op.create_index(
        "ix_backfill_scope_history",
        "backfill_interval_manifest",
        ["measurement_id", "start_utc", "id"],
    )
    op.add_column(
        "raw_results",
        sa.Column(
            "backfill_attempt_id",
            sa.BigInteger(),
            sa.ForeignKey("backfill_interval_manifest.id"),
        ),
    )
    op.create_index("ix_raw_backfill_attempt", "raw_results", ["backfill_attempt_id"])


def downgrade() -> None:
    op.drop_index("ix_raw_backfill_attempt", table_name="raw_results")
    op.drop_column("raw_results", "backfill_attempt_id")
    op.drop_index("ix_backfill_scope_history", table_name="backfill_interval_manifest")
    op.drop_column("backfill_interval_manifest", "gap_id")
    op.drop_column("backfill_interval_manifest", "evidence")
    op.drop_table("collection_gaps")
