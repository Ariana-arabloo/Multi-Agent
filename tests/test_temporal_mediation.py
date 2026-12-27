import asyncio
import json
import os

from uuid import uuid4

import pytest

from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
)

from temporalio.worker import Worker

from activities import (
    SnapshotActivities,
    run_graph_activity,
)

from workflows import AgenticWorkflow

from tests.test_project_status import project  # noqa: F401

from tests.test_workflow_freezing import wait_for_freeze


@pytest.mark.asyncio
async def test_temporal_mediation_resume(project):

    pool, project_id, _ = project

    # اتصال به Temporal واقعی
    client = await Client.connect(
        os.environ["TEMPORAL_ADDRESS"]
    )

    queue = f"mediation-test-{uuid4()}"

    activities = SnapshotActivities(pool)

    # اجرای Worker واقعی
    async with Worker(
        client,
        task_queue=queue,
        workflows=[AgenticWorkflow],
        activities=[
            run_graph_activity,
            activities.save_freeze,
            activities.set_project_status,
        ],
    ):

        # شروع Workflow
        handle = await client.start_workflow(
            AgenticWorkflow.run,
            args=[project_id, "Write a calculator"],
            id=f"mediation-test-{uuid4()}",
            task_queue=queue,
        )

        try:

            print("\n--- HUMAN MEDIATION TEST ---")
            print("Workflow ID:", handle.id)

            # انتظار برای فریز اول
            first = await wait_for_freeze(handle, 1)

            assert first["frozen"] is True
            assert first["freeze_seq"] == 1
            assert first["decision_received"] is False

            print("PASS: Workflow frozen")
            print("First snapshot:", first["snapshot_id"])

            # بررسی وضعیت پروژه در دیتابیس
            status = await pool.fetchval(
                "SELECT status FROM projects WHERE id=$1",
                project_id,
            )

            assert status == "Waiting_for_Human"

            print("PASS: Project is Waiting_for_Human")

            # دریافت چک‌پوینت اول
            first_data = await pool.fetchval(
                """
                SELECT state_data
                FROM execution_states
                WHERE id=$1
                """,
                first["snapshot_id"],
            )

            first_state = json.loads(first_data)

            assert first_state["iteration_count"] == 3

            # ارسال تصمیم دستی
            manual_decision = {
                "action": "manual_prompt",
                "manual_instruction": "Fix the security bug",
            }

            await handle.signal(
                AgenticWorkflow.submit_mediation,
                args=[1, manual_decision],
            )

            print("PASS: Manual signal sent")

            # انتظار برای اجرای مجدد عامل‌ها
            # و رسیدن به فریز دوم
            second = await wait_for_freeze(handle, 2)

            assert second["freeze_seq"] == 2

            assert (
                first["snapshot_id"]
                != second["snapshot_id"]
            )

            print("PASS: Workflow resumed successfully")
            print("Second snapshot:", second["snapshot_id"])

            # دریافت وضعیت جدید گراف
            second_data = await pool.fetchval(
                """
                SELECT state_data
                FROM execution_states
                WHERE id=$1
                """,
                second["snapshot_id"],
            )

            second_state = json.loads(second_data)

            # بررسی تزریق تصمیم به گراف
            assert (
                second_state["mediation_decision"]
                == manual_decision
            )

            print("PASS: Decision injected into GraphState")

            # بررسی حفظ پیام‌های قبلی
            old_messages = first_state["messages"]
            new_messages = second_state["messages"]

            assert (
                new_messages[:len(old_messages)]
                == old_messages
            )

            print("PASS: Previous messages preserved")

            # بررسی پیام دستی کاربر
            user_message = new_messages[len(old_messages)]

            assert user_message["type"] == "human"

            assert (
                user_message["data"]["content"]
                == manual_decision["manual_instruction"]
            )

            print("PASS: Human instruction added")

            # بررسی تولید پاسخ جدید از عامل
            agent_message = new_messages[
                len(old_messages) + 1
            ]

            assert agent_message["type"] == "ai"

            print("PASS: New agent output received")

            # بررسی اجرای سه تلاش جدید
            assert second_state["iteration_count"] == 3

            assert (
                len(second_state["conflicts"])
                == len(first_state["conflicts"]) + 3
            )

            print("PASS: New iteration cycle executed")

            # ارسال تصمیم قدیمی
            await handle.signal(
                AgenticWorkflow.submit_mediation,
                args=[
                    1,
                    {
                        "action": "force_agent",
                        "target_agent": "developer_agent",
                    },
                ],
            )

            # ارسال تصمیم معتبر برای فریز دوم
            risk_decision = {
                "action": "accept_risk",
            }

            await handle.signal(
                AgenticWorkflow.submit_mediation,
                args=[2, risk_decision],
            )

            print("PASS: Accept risk signal sent")

            # انتظار برای پایان Workflow
            result = await asyncio.wait_for(
                handle.result(),
                timeout=30,
            )

            assert result["status"] == "Completed"

            assert result["iteration_count"] == 0

            assert result["mediation_decision"] == risk_decision

            print("PASS: Stale signal ignored")
            print("PASS: Iteration counter reset")
            print("PASS: Workflow completed")

            # بررسی وضعیت نهایی پروژه
            final_status = await pool.fetchval(
                "SELECT status FROM projects WHERE id=$1",
                project_id,
            )

            assert final_status == "Completed"

            print("PASS: Database status updated")
            print("Final status:", final_status)

        finally:

            # پاک‌سازی Workflow در صورت شکست تست
            description = await handle.describe()

            if (
                description.status
                == WorkflowExecutionStatus.RUNNING
            ):
                await handle.terminate("Test cleanup")