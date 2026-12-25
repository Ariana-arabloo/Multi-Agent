"""add_workflow_run_id_and_gin_index_to_execution_states

Revision ID: a1d5b7b50585
Revises: f59d70cfd62f
Create Date: 2026-12-25 22:38:22.517916

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'a1d5b7b50585'
down_revision: Union[str, Sequence[str], None] = 'f59d70cfd62f'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:

    op.add_column(
        "execution_states",
        sa.Column("workflow_run_id", sa.String(255), nullable=True)
    )

    op.add_column(
        "execution_states",
        sa.Column("freeze_seq", sa.Integer(), nullable=True)
    )

    op.create_unique_constraint(
        "uq_freeze",
        "execution_states",
        ["workflow_run_id", "freeze_seq"]
    )

    op.create_index(
        "ix_execution_states_state_data_gin",
        "execution_states",
        ["state_data"],
        postgresql_using="gin"
    )


def downgrade() -> None:

    op.drop_index(
        "ix_execution_states_state_data_gin",
        table_name="execution_states"
    )

    op.drop_constraint(
        "uq_freeze",
        "execution_states",
        type_="unique"
    )

    op.drop_column("execution_states", "freeze_seq")

    op.drop_column("execution_states", "workflow_run_id")