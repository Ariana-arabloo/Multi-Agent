"""Add decision maker identity to human interventions."""

from alembic import op
import sqlalchemy as sa


revision = "d84f21a6b903"

down_revision = "c37a0d4bf923"

branch_labels = None

depends_on = None


def upgrade():

    # ذخیره شناسه تصمیم‌گیرنده
    op.add_column(
        "human_interventions",
        sa.Column(
            "decided_by",
            sa.Text(),
            nullable=True,
        ),
    )


def downgrade():

    op.drop_column(
        "human_interventions",
        "decided_by",
    )