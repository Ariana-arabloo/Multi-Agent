import asyncpg
import httpx

from mediation import resume_fields
from temporalio import activity
from langchain_core.messages import (
    HumanMessage,
    messages_from_dict,
)

from graph import build_graph
from app.snapshots import save_snapshot, serialize_state


@activity.defn
async def call_litellm_activity(prompt: str) -> str:

    litellm_url = "http://localhost:4000/chat/completions"

    payload = {
        "model": "gpt-3.5-turbo",
        "messages": [
            {"role": "user", "content": prompt}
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

    # ادامه اجرای گراف بعد از تصمیم انسان
    else:

        if mediation_decision is None:

            raise ValueError(
                "A human decision is required"
            )

        # آماده‌سازی تصمیم و ریست شمارنده
        fields, instruction = resume_fields(
            mediation_decision
        )

        # حفظ اطلاعات قبلی و تزریق تصمیم جدید
        state = {
            **previous_state,
            **fields,
            "messages": messages_from_dict(
                previous_state["messages"]
            ) + [
                HumanMessage(content=instruction)
            ],
        }

    # اجرای گراف
    result = await build_graph().ainvoke(
        state,
        {"recursion_limit": 12},
    )

    return serialize_state(result)

class SnapshotActivities:

    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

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

        return await save_snapshot(
            self.pool,
            project_id,
            workflow_run_id,
            freeze_seq,
            state,
            workflow_id=workflow_id,
        )

    @activity.defn(name="set_project_status")
    async def set_project_status(
        self,
        project_id: int,
        status: str,
        snapshot_id: int | None,
    ) -> None:

        if status not in ("Running", "Completed"):
            raise ValueError("Invalid project status")

        async with self.pool.acquire() as conn:

            async with conn.transaction():

                project = await conn.fetchrow(
                    "SELECT status FROM projects WHERE id=$1 FOR UPDATE",
                    project_id,
                )

                if project is None:
                    raise ValueError("Project not found")

                if snapshot_id is not None:

                    latest_id = await conn.fetchval(
                        """
                        SELECT id FROM execution_states
                        WHERE project_id=$1
                          AND workflow_run_id IS NOT NULL
                        ORDER BY id DESC LIMIT 1
                        """,
                        project_id,
                    )

                    if latest_id != snapshot_id:
                        raise ValueError("Stale snapshot")

                if status == "Running" and project["status"] == "Completed":
                    raise ValueError("Project already completed")

                await conn.execute(
                    """
                    UPDATE projects
                    SET status=$2, paused_at=NULL
                    WHERE id=$1
                    """,
                    project_id,
                    status,
                )