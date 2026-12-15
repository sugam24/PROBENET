"""Create the backfill interval manifest."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "631782acbd6e"
down_revision = "e4c4ea2cf8bb"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "backfill_interval_manifest",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("measurement_id", sa.BigInteger(), nullable=False),
        sa.Column("start_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("stop_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "probe_ids",
            postgresql.ARRAY(sa.BigInteger()),
            server_default=sa.text("'{}'::bigint[]"),
            nullable=False,
        ),
        sa.Column("status", sa.String(), server_default="pending", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("error", sa.Text()),
        sa.CheckConstraint("measurement_id > 0", name="ck_backfill_measurement_id"),
        sa.CheckConstraint("start_utc < stop_utc", name="ck_backfill_interval_order"),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'succeeded', 'failed', 'incomplete')",
            name="ck_backfill_status",
        ),
        sa.CheckConstraint(
            "(started_at IS NOT NULL) = (status <> 'pending') AND "
            "(finished_at IS NOT NULL) = "
            "(status IN ('succeeded', 'failed', 'incomplete'))",
            name="ck_backfill_status_timestamps",
        ),
        sa.CheckConstraint(
            "CASE WHEN status IN ('failed', 'incomplete') "
            "THEN error IS NOT NULL AND btrim(error) <> '' ELSE error IS NULL END",
            name="ck_backfill_status_error",
        ),
    )
    op.create_index(
        "uq_backfill_active_interval",
        "backfill_interval_manifest",
        ["measurement_id", "start_utc", "stop_utc", "probe_ids"],
        unique=True,
        postgresql_where=sa.text("status IN ('pending', 'running')"),
    )


def downgrade() -> None:
    op.drop_table("backfill_interval_manifest")
