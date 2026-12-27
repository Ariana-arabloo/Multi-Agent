"""Add human mediation and Temporal workflow identity."""

from alembic import op


revision = "c37a0d4bf923"
down_revision = "90766f909014"
branch_labels = None
depends_on = None


def upgrade():

    # ذخیره شناسه Workflow
    op.execute(
        """
        ALTER TABLE execution_states
        ADD COLUMN workflow_id TEXT
        """
    )

    # اتصال تصمیم انسان به چک‌پوینت مربوطه
    op.execute(
        """
        ALTER TABLE human_interventions

        ADD COLUMN execution_state_id INTEGER
            REFERENCES execution_states(id),

        ADD COLUMN decision JSONB,

        ADD COLUMN next_attempt_at TIMESTAMPTZ,

        ADD COLUMN attempts INTEGER
            NOT NULL DEFAULT 0,

        ADD CONSTRAINT uq_mediation_freeze
            UNIQUE (execution_state_id),

        ADD CONSTRAINT ck_mediation_payload
        CHECK (
            (
                execution_state_id IS NULL
                AND decision IS NULL
            )
            OR
            (
                execution_state_id IS NOT NULL
                AND decision IS NOT NULL
                AND jsonb_typeof(decision) = 'object'
                AND COALESCE(decision->>'action', '') IN (
                    'manual_prompt',
                    'force_agent',
                    'accept_risk'
                )
            )
        )
        """
    )

    # افزایش سرعت دریافت تصمیم‌های در انتظار ارسال
    op.execute(
        """
        CREATE INDEX ix_mediation_due
        ON human_interventions(next_attempt_at)
        WHERE status = 'pending'
        AND execution_state_id IS NOT NULL
        """
    )

    # افزایش سرعت دریافت آخرین Snapshot پروژه
    op.execute(
        """
        CREATE INDEX ix_project_latest_freeze
        ON execution_states(project_id, id DESC)
        WHERE workflow_run_id IS NOT NULL
        """
    )


def downgrade():

    op.execute(
        "DROP INDEX ix_project_latest_freeze"
    )

    op.execute(
        "DROP INDEX ix_mediation_due"
    )

    op.execute(
        """
        ALTER TABLE human_interventions
        DROP CONSTRAINT ck_mediation_payload,
        DROP CONSTRAINT uq_mediation_freeze,
        DROP COLUMN attempts,
        DROP COLUMN next_attempt_at,
        DROP COLUMN decision,
        DROP COLUMN execution_state_id
        """
    )

    op.execute(
        """
        ALTER TABLE execution_states
        DROP COLUMN workflow_id
        """
    )