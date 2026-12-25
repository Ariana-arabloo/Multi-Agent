"""add status and paused_at to projects

Revision ID: 90766f909014
Revises: a1d5b7b50585
Create Date: 2026-12-25 23:57:32.540952

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '90766f909014'
down_revision: Union[str, Sequence[str], None] = 'a1d5b7b50585'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add project status and pause timestamp."""

    # اضافه کردن وضعیت پروژه
    op.add_column(
        "projects",
        sa.Column(
            "status",
            sa.String(length=50),
            nullable=True,
        )
    )

    # اضافه کردن زمان توقف پروژه
    op.add_column(
        "projects",
        sa.Column(
            "paused_at",
            sa.DateTime(timezone=True),
            nullable=True,
        )
    )

    # ایجاد ایندکس برای پروژه‌های منتظر تصمیم انسان
    op.create_index(
        "ix_projects_waiting_for_human",
        "projects",
        ["paused_at"],
        postgresql_where=sa.text(
            "status = 'Waiting_for_Human'"
        ),
    )


def downgrade() -> None:
    """Remove project status and pause timestamp."""

    op.drop_index(
        "ix_projects_waiting_for_human",
        table_name="projects",
    )

    op.drop_column(
        "projects",
        "paused_at"
    )

    op.drop_column(
        "projects",
        "status"
    )