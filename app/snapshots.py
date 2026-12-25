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


# تبدیل کل GraphState به ساختار قابل ذخیره‌سازی
def serialize_state(state: dict) -> dict:

    return json.loads(
        json.dumps(
            state,
            default=_encode,
            ensure_ascii=False,
            allow_nan=False,
        )
    )


# ذخیره چک‌پوینت در PostgreSQL
async def insert_snapshot(
    conn: asyncpg.Connection,
    project_id: int,
    workflow_run_id: str,
    freeze_seq: int,
    state: dict,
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
            updated_at
        )
        VALUES (
            $1,
            $2,
            $3,
            $4::jsonb,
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
    )

    # تشخیص جدید یا تکراری بودن چک‌پوینت
    is_new_snapshot = snapshot_id is not None

    # جلوگیری از ثبت مجدد چک‌پوینت هنگام Retry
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


# ذخیره چک‌پوینت و تغییر وضعیت پروژه
async def save_snapshot(
    pool: asyncpg.Pool,
    project_id: int,
    workflow_run_id: str,
    freeze_seq: int,
    state: dict,
) -> int:

    # اضافه کردن وضعیت فریز به JSONB
    freeze_state = {
        **state,
        "status": WAITING_FOR_HUMAN,
    }

    async with pool.acquire() as conn:

        # اجرای هر دو عملیات در یک تراکنش مشترک
        async with conn.transaction():

            # ذخیره اطلاعات GraphState
            snapshot_id, is_new_snapshot = await insert_snapshot(
                conn,
                project_id,
                workflow_run_id,
                freeze_seq,
                freeze_state,
            )

            # تغییر وضعیت پروژه فقط برای چک‌پوینت جدید
            if is_new_snapshot:

                await mark_project_waiting_for_human(
                    conn,
                    project_id,
                )

            return snapshot_id