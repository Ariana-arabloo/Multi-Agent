import json

import asyncpg

from langchain_core.messages import (
    BaseMessage,
    message_to_dict,
)

from app.events import publish_event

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

    # اعتبارسنجی شناسه اجرای Workflow
    if not workflow_run_id.strip() or freeze_seq < 1:
        raise ValueError("Invalid freeze identity")

    # تبدیل وضعیت گراف به JSON
    state_json = json.dumps(
        state,
        default=_encode,
        ensure_ascii=False,
        allow_nan=False,
    )

    # ثبت Snapshot و جلوگیری از ثبت تکراری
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

    # ثبت موفق Snapshot جدید
    if snapshot_id is not None:
        return snapshot_id, True

    # دریافت Snapshot قبلی هنگام Retry
    snapshot_id = await conn.fetchval(
        """
        SELECT id
        FROM execution_states
        WHERE project_id = $1
          AND workflow_run_id = $2
          AND freeze_seq = $3
          AND (state_data - 'conflict_summary') =
              ($4::jsonb - 'conflict_summary')
        """,
        project_id,
        workflow_run_id,
        freeze_seq,
        state_json,
    )

    # جلوگیری از ثبت اطلاعات متفاوت برای یک فریز
    if snapshot_id is None:
        raise ValueError(
            "Conflicting snapshot for this run and freeze"
        )

    return snapshot_id, False


# ذخیره Snapshot و انتشار رویداد توقف پروژه
async def save_snapshot(
    pool: asyncpg.Pool,
    project_id: int,
    workflow_run_id: str,
    freeze_seq: int,
    state: dict,
    workflow_id: str | None = None,
) -> int:

    # آماده‌سازی وضعیت پروژه در زمان توقف
    freeze_state = {
        **state,
        "status": WAITING_FOR_HUMAN,
    }
    # جلوگیری از انتقال خلاصه فریز قبلی
    freeze_state.pop("conflict_summary", None)

    # دریافت اطلاعات گره‌های درگیر تعارض
    source_node = freeze_state.get("source_node")
    target_node = freeze_state.get("target_node")

    # اعتبارسنجی اطلاعات تعارض واقعی
    if state.get("status") == "human_mediation":

        if (
            not isinstance(source_node, str)
            or not source_node.strip()
            or not isinstance(target_node, str)
            or not target_node.strip()
        ):
            raise ValueError(
                "Missing conflict source_node or target_node"
            )

    # دریافت اتصال از Connection Pool
    async with pool.acquire() as conn:

        # اجرای تمام عملیات در یک تراکنش
        async with conn.transaction():

            # ذخیره Snapshot
            snapshot_id, is_new_snapshot = await insert_snapshot(
                conn,
                project_id,
                workflow_run_id,
                freeze_seq,
                freeze_state,
                workflow_id,
            )

            # جلوگیری از تغییر وضعیت و ارسال رویداد تکراری
            if not is_new_snapshot:
                return snapshot_id

            # تغییر وضعیت پروژه به انتظار برای انسان
            await mark_project_waiting_for_human(
                conn,
                project_id,
            )

            # انتشار رویداد توقف برای تعارض دارای شناسه گره‌ها
            if source_node and target_node:

                await publish_event(
                    conn=conn,
                    event_type="ACTION_REQUIRED",
                    project_id=project_id,
                    execution_state_id=snapshot_id,
                    status=WAITING_FOR_HUMAN,
                    source_node=source_node,
                    target_node=target_node,
                    reason=(
                        freeze_state.get("stop_reason")
                        or "logical_deadlock"
                    ),
                )

            return snapshot_id