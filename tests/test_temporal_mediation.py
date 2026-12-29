import asyncio
import json
import os

from uuid import uuid4

import pytest

from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
)

from activities import (
    SnapshotActivities,
    run_graph_activity,
)

from workflows import AgenticWorkflow

from tests.test_project_status import project  # noqa: F401

from tests.test_workflow_freezing import (
    wait_for_freeze,
    scheduled_activities,
    create_test_worker,
)


# تست یکپارچه تصمیم انسان و خلاصه‌سازی تعارض
@pytest.mark.asyncio
async def test_temporal_mediation_resume(
    project,
    mock_conflict_summarizer,
):

    pool, project_id, _ = project

    mock_service, summaries = mock_conflict_summarizer

    # اتصال به Temporal
    client = await Client.connect(
        os.getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    )

    queue = f"mediation-test-{uuid4()}"

    activities = SnapshotActivities(pool)

    # ایجاد Worker آزمایشی
    async with create_test_worker(
        client,
        queue,
        activities,
        run_graph_activity,
    ):

        handle = await client.start_workflow(
            AgenticWorkflow.run,
            args=[project_id, "Write a calculator"],
            id=f"mediation-test-{uuid4()}",
            task_queue=queue,
        )

        try:

            print("\n--- HUMAN MEDIATION TEST ---")
            print("Workflow ID:", handle.id)

            # مرحله اول: انتظار برای فریز
            first = await wait_for_freeze(handle, 1)

            assert first["frozen"] is True
            assert first["freeze_seq"] == 1
            assert first["decision_received"] is False

            print("PASS: Workflow frozen")
            print("First snapshot:", first["snapshot_id"])

            # بررسی وضعیت پروژه
            status = await pool.fetchval(
                """
                SELECT status
                FROM projects
                WHERE id = $1
                """,
                project_id,
            )

            assert status == "Waiting_for_Human"

            # دریافت چک‌پوینت اول
            first_data = await pool.fetchval(
                """
                SELECT state_data
                FROM execution_states
                WHERE id = $1
                """,
                first["snapshot_id"],
            )

            first_state = json.loads(first_data)

            old_messages = first_state["messages"]

            assert first_state["iteration_count"] == 3

            # بررسی خلاصه فریز اول
            assert (
                first_state["conflict_summary"]
                == summaries[0].model_dump()
            )

            assert mock_service.await_count == 1

            print("PASS: First summary stored")
            print(
                "First summary:",
                first_state["conflict_summary"][
                    "one_line_summary"
                ],
            )

            # ارسال تصمیم دستی انسان
            manual_decision = {
                "action": "manual_prompt",
                "manual_instruction": (
                    "Fix the authentication security bug"
                ),
            }

            await handle.signal(
                AgenticWorkflow.submit_mediation,
                args=[1, manual_decision],
            )

            print("PASS: Manual signal sent")

            # مرحله دوم: انتظار برای فریز مجدد
            second = await wait_for_freeze(handle, 2)

            assert second["frozen"] is True
            assert second["freeze_seq"] == 2

            assert (
                first["snapshot_id"]
                != second["snapshot_id"]
            )

            print("PASS: Workflow resumed successfully")
            print("Second snapshot:", second["snapshot_id"])

            # دریافت چک‌پوینت دوم
            second_data = await pool.fetchval(
                """
                SELECT state_data
                FROM execution_states
                WHERE id = $1
                """,
                second["snapshot_id"],
            )

            second_state = json.loads(second_data)

            # بررسی ذخیره تصمیم انسان
            assert (
                second_state["mediation_decision"]
                == manual_decision
            )

            print("PASS: Human decision stored")

            # بررسی خلاصه جدید
            assert (
                second_state["conflict_summary"]
                == summaries[1].model_dump()
            )

            assert (
                first_state["conflict_summary"]
                != second_state["conflict_summary"]
            )

            assert mock_service.await_count == 2

            print("PASS: Second summary stored")
            print("PASS: Previous summary not reused")

            print(
                "Second summary:",
                second_state["conflict_summary"][
                    "one_line_summary"
                ],
            )

            # بررسی حفظ خلاصه فریز قبلی
            original_summary = await pool.fetchval(
                """
                SELECT state_data->'conflict_summary'
                FROM execution_states
                WHERE id = $1
                """,
                first["snapshot_id"],
            )

            assert (
                json.loads(original_summary)
                == summaries[0].model_dump()
            )

            print("PASS: First snapshot preserved")

            # بررسی حفظ تاریخچه پیام‌های قبلی
            new_messages = second_state["messages"]

            assert len(new_messages) > len(old_messages)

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

            # بررسی پاسخ جدید عامل
            agent_message = new_messages[
                len(old_messages) + 1
            ]

            assert agent_message["type"] == "ai"

            print("PASS: New agent output received")

            # بررسی اجرای چرخه جدید
            assert second_state["iteration_count"] == 3

            assert (
                len(second_state["conflicts"])
                == len(first_state["conflicts"]) + 3
            )

            print("PASS: New iteration cycle executed")

            # بررسی ترتیب Activityها
            history = await scheduled_activities(handle)

            assert history == [
                "run_graph_activity",
                "save_freeze",
                "summarize_freeze",
                "set_project_status",
                "run_graph_activity",
                "save_freeze",
                "summarize_freeze",
            ]

            print("PASS: Activity history verified")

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

            # ارسال تصمیم معتبر پذیرش ریسک
            risk_decision = {
                "action": "accept_risk",
            }

            await handle.signal(
                AgenticWorkflow.submit_mediation,
                args=[2, risk_decision],
            )

            print("PASS: Accept risk signal sent")

            # انتظار برای تکمیل Workflow
            result = await asyncio.wait_for(
                handle.result(),
                timeout=30,
            )

            assert result["status"] == "Completed"

            assert result["iteration_count"] == 0

            assert (
                result["mediation_decision"]
                == risk_decision
            )

            # جلوگیری از خلاصه‌سازی غیرضروری
            assert mock_service.await_count == 2

            print("PASS: Stale signal ignored")
            print("PASS: Iteration counter reset")
            print("PASS: No extra summarization")
            print("PASS: Workflow completed")

            # بررسی وضعیت نهایی دیتابیس
            final_status = await pool.fetchval(
                """
                SELECT status
                FROM projects
                WHERE id = $1
                """,
                project_id,
            )

            assert final_status == "Completed"

            snapshot_count = await pool.fetchval(
                """
                SELECT COUNT(*)
                FROM execution_states
                WHERE project_id = $1
                """,
                project_id,
            )

            assert snapshot_count == 2

            print("\n--- FINAL RESULT ---")
            print("Snapshots:", snapshot_count)
            print("Summarizer calls:", mock_service.await_count)
            print("Final status:", final_status)

        finally:

            # پاک‌سازی Workflow آزمایشی
            description = await handle.describe()

            if (
                description.status
                == WorkflowExecutionStatus.RUNNING
            ):

                await handle.terminate(
                    "Test cleanup"
                )