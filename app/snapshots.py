import json

import asyncpg

from langchain_core.messages import (
    BaseMessage,
    message_to_dict,
)

from app.repositories.projects import (
    WAITING_FOR_HUMAN,
    mark_project_waiting_for_human,
)


# تبدیل پیام‌های LangChain به JSON
def _encode(value):

    if isinstance(value, BaseMessage):
        return message_to_dict(value)

    raise TypeError(
        f"Unsupported snapshot type: {type(value).__name__}"
    )


# تبدیل GraphState به ساختار قابل ذخیره‌سازی
def serialize_state(state: dict) -> dict:

    return json.loads(
        json.dumps(
            state,
            default=_encode,
            ensure_ascii=False,
            allow_nan=False,
        )
    )


# ثبت Snapshot در PostgreSQL
async def insert_snapshot(
    conn: asyncpg.Connection,
    project_id: int,
    workflow_run_id: str,
    freeze_seq: int,
    state: dict,
    workflow_id: str | None = None,
) -> tuple[int, bool]:

    if not workflow_run_id.strip() or freeze_seq < 1:
        raise ValueError("Invalid freeze identity")

    state_json = json.dumps(
        state,
        default=_encode,
        ensure_ascii=False,
        allow_nan=False,
    )

    snapshot_id = await conn.fetchval(
        """
        INSERT INTO execution_states (
            project_id,
            workflow_run_id,
            freeze_seq,
            state_data,
            workflow_id,
            updated_at
        )
        VALUES (
            $1,
            $2,
            $3,
            $4::jsonb,
            $5,
            CURRENT_TIMESTAMP AT TIME ZONE 'UTC'
        )
        ON CONFLICT ON CONSTRAINT uq_freeze
        DO NOTHING
        RETURNING id
        """,
        project_id,
        workflow_run_id,
        freeze_seq,
        state_json,
        workflow_id,
    )

    is_new_snapshot = snapshot_id is not None

    # جلوگیری از ثبت Snapshot تکراری
    if snapshot_id is None:

        snapshot_id = await conn.fetchval(
            """
            SELECT id
            FROM execution_states
            WHERE project_id = $1
              AND workflow_run_id = $2
              AND freeze_seq = $3
              AND state_data = $4::jsonb
            """,
            project_id,
            workflow_run_id,
            freeze_seq,
            state_json,
        )

        if snapshot_id is None:

            raise ValueError(
                "Conflicting snapshot for this run and freeze"
            )

    return snapshot_id, is_new_snapshot


# ذخیره Snapshot و تغییر وضعیت پروژه
async def save_snapshot(
    pool: asyncpg.Pool,
    project_id: int,
    workflow_run_id: str,
    freeze_seq: int,
    state: dict,
    workflow_id: str | None = None,
) -> int:

    freeze_state = {
        **state,
        "status": WAITING_FOR_HUMAN,
    }

    async with pool.acquire() as conn:

        async with conn.transaction():

            snapshot_id, is_new_snapshot = await insert_snapshot(
                conn,
                project_id,
                workflow_run_id,
                freeze_seq,
                freeze_state,
                workflow_id,
            )

            if is_new_snapshot:

                await mark_project_waiting_for_human(
                    conn,
                    project_id,
                )

            return snapshot_id