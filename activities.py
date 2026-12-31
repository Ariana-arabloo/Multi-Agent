import asyncio
import json
import logging
import os

import asyncpg
import httpx

from redis.asyncio import Redis

from temporalio import activity

from langchain_core.messages import (
    HumanMessage,
    messages_from_dict,
)

from graph import build_graph

from mediation import resume_fields

from app.events import publish_event

from app.mediation_socket import (
    MediationConnectionManager,
    MediationEvent,
)

from app.snapshots import (
    save_snapshot,
    serialize_state,
)

from app.repositories.projects import WAITING_FOR_HUMAN

from app.core.conflict_summarizer import (
    summarize_conflict,
)


logger = logging.getLogger(__name__)


# انتشار هشدار آماده شدن خلاصه داوری
async def publish_mediation_alert(
    project_id: int,
    snapshot_id: int,
) -> None:

    redis_url = os.getenv(
        "REDIS_URL",
        "redis://127.0.0.1:6379/0",
    )

    try:

        async with asyncio.timeout(2):

            async with Redis.from_url(redis_url) as redis:

                manager = MediationConnectionManager(
                    redis
                )

                await manager.publish(
                    MediationEvent(
                        type="MEDIATION_ALERT",
                        project_id=project_id,
                        execution_state_id=snapshot_id,
                    )
                )

    except Exception:

        # خطای Redis نباید باعث شکست ذخیره خلاصه شود
        logger.exception(
            "Mediation alert failed for snapshot %s",
            snapshot_id,
        )


# فراخوانی مدل زبانی از طریق LiteLLM
@activity.defn
async def call_litellm_activity(prompt: str) -> str:

    litellm_url = "http://localhost:4000/chat/completions"

    payload = {
        "model": "gpt-3.5-turbo",
        "messages": [
            {
                "role": "user",
                "content": prompt,
            }
        ],
    }

    async with httpx.AsyncClient() as client:

        response = await client.post(
            litellm_url,
            json=payload,
            timeout=60.0,
        )

        response.raise_for_status()

        return response.json()["choices"][0]["message"]["content"]


# اجرای گراف عامل‌ها
@activity.defn
async def run_graph_activity(
    prompt: str,
    previous_state: dict | None = None,
    mediation_decision: str | dict | None = None,
) -> dict:

    # اجرای اولیه گراف
    if previous_state is None:

        state = {
            "messages": [
                HumanMessage(content=prompt)
            ],
            "iteration_count": 0,
            "is_approved": False,
            "variables": {},
            "conflicts": [],
            "history": [],
            "status": "Running",
        }

    # ادامه اجرای گراف بعد از دریافت تصمیم انسان
    else:

        if mediation_decision is None:

            raise ValueError(
                "A human decision is required"
            )

        # آماده‌سازی تصمیم و ریست شمارنده
        fields, instruction = resume_fields(
            mediation_decision
        )

        # بازیابی پیام‌های قبلی
        previous_messages = messages_from_dict(
            previous_state["messages"]
        )

        # اضافه کردن تصمیم انسان با حفظ اطلاعات قبلی
        state = {
            **previous_state,
            **fields,
            "messages": previous_messages + [
                HumanMessage(content=instruction)
            ],
        }

    # اجرای LangGraph
    result = await build_graph().ainvoke(
        state,
        {"recursion_limit": 12},
    )

    # تبدیل خروجی به ساختار قابل انتقال در Temporal
    return serialize_state(result)


# مدیریت Snapshot و وضعیت پروژه
class SnapshotActivities:

    def __init__(self, pool: asyncpg.Pool):

        self.pool = pool

    # ذخیره وضعیت پروژه هنگام فریز شدن
    @activity.defn(name="save_freeze")
    async def save_freeze(
        self,
        project_id: int,
        workflow_run_id: str,
        freeze_seq: int,
        state: dict,
    ) -> int:

        if state.get("status") != "human_mediation":

            raise ValueError(
                "Graph has not reached human mediation"
            )

        # دریافت شناسه Workflow از Temporal
        workflow_id = (
            activity.info().workflow_id
            if activity.in_activity()
            else None
        )

        # ذخیره Snapshot و انتشار ACTION_REQUIRED
        return await save_snapshot(
            self.pool,
            project_id,
            workflow_run_id,
            freeze_seq,
            state,
            workflow_id=workflow_id,
        )

    # خلاصه‌سازی خودکار تعارض پس از ذخیره فریز
    @activity.defn(name="summarize_freeze")
    async def summarize_freeze(
        self,
        snapshot_id: int,
    ) -> None:

        # دریافت پیام‌ها در صورت نبود خلاصه قبلی
        messages = await self.pool.fetchval(
            """
            SELECT state_data->'messages'
            FROM execution_states
            WHERE id = $1
              AND NOT (state_data ? 'conflict_summary')
            """,
            snapshot_id,
        )

        # جلوگیری از فراخوانی مجدد مدل
        if messages is None:
            return

        # اجرای سرویس خلاصه‌سازی
        summary = await summarize_conflict(
            {
                "messages": json.loads(messages)
            }
        )

        # ذخیره خلاصه و دریافت شناسه پروژه
        project_id = await self.pool.fetchval(
            """
            UPDATE execution_states

            SET state_data = jsonb_set(
                state_data,
                '{conflict_summary}',
                $2::jsonb
            )

            WHERE id = $1
              AND NOT (state_data ? 'conflict_summary')

            RETURNING project_id
            """,
            snapshot_id,
            summary.model_dump_json(),
        )

        # جلوگیری از انتشار تکراری هشدار
        if project_id is None:
            return

        # انتشار هشدار پس از ذخیره موفق خلاصه
        await publish_mediation_alert(
            project_id,
            snapshot_id,
        )

    # تغییر وضعیت پروژه و انتشار رویداد ازسرگیری
    @activity.defn(name="set_project_status")
    async def set_project_status(
        self,
        project_id: int,
        status: str,
        snapshot_id: int | None,
    ) -> None:

        # اعتبارسنجی وضعیت جدید
        if status not in ("Running", "Completed"):

            raise ValueError(
                "Invalid project status"
            )

        # دریافت اتصال از Connection Pool
        async with self.pool.acquire() as conn:

            async with conn.transaction():

                # قفل کردن پروژه
                project = await conn.fetchrow(
                    """
                    SELECT status
                    FROM projects
                    WHERE id = $1
                    FOR UPDATE
                    """,
                    project_id,
                )

                if project is None:

                    raise ValueError(
                        "Project not found"
                    )

                current_status = project["status"]

                # بررسی معتبر بودن آخرین Snapshot
                if snapshot_id is not None:

                    latest_id = await conn.fetchval(
                        """
                        SELECT id
                        FROM execution_states
                        WHERE project_id = $1
                          AND workflow_run_id IS NOT NULL
                        ORDER BY id DESC
                        LIMIT 1
                        """,
                        project_id,
                    )

                    if latest_id != snapshot_id:

                        raise ValueError(
                            "Stale snapshot"
                        )

                # جلوگیری از اجرای مجدد پروژه تکمیل‌شده
                if (
                    status == "Running"
                    and current_status == "Completed"
                ):

                    raise ValueError(
                        "Project already completed"
                    )

                # جلوگیری از انتشار رویداد تکراری
                if current_status == status:
                    return

                # تشخیص ازسرگیری بعد از داوری
                is_resuming = (
                    status == "Running"
                    and current_status == WAITING_FOR_HUMAN
                )

                if is_resuming and snapshot_id is None:

                    raise ValueError(
                        "Snapshot ID is required to resume project"
                    )

                # تغییر وضعیت پروژه
                await conn.execute(
                    """
                    UPDATE projects
                    SET
                        status = $2,
                        paused_at = NULL
                    WHERE id = $1
                    """,
                    project_id,
                    status,
                )

                # انتشار رویداد SSE قبلی
                if is_resuming and snapshot_id is not None:

                    await publish_event(
                        conn=conn,
                        event_type="RESUMED",
                        project_id=project_id,
                        execution_state_id=snapshot_id,
                        status="Running",
                    )