"""Index canonical ingestion timestamps for pipeline health."""

from alembic import op

revision = "80826f953ab1"
down_revision = "60d331a6e2bc"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index("ix_raw_results_persisted_at", "raw_results", ["persisted_at"])


def downgrade() -> None:
    op.drop_index("ix_raw_results_persisted_at", table_name="raw_results")
