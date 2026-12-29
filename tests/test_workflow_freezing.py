import asyncio
import json
import os

from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from temporalio import activity
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.worker import Worker

from activities import SnapshotActivities, run_graph_activity
from schemas import ConflictSummarySchema
from workflows import AgenticWorkflow

from tests.test_project_status import project  # noqa: F401


# انتظار برای فریز شدن Workflow
async def wait_for_freeze(handle, seq):

    async with asyncio.timeout(30):

        while True:

            result = await handle.query(
                AgenticWorkflow.freeze_status
            )

            if result["frozen"] and result["freeze_seq"] == seq:
                return result

            await asyncio.sleep(0.2)


# دریافت تاریخچه Activityهای اجراشده
async def scheduled_activities(handle):

    history = await handle.fetch_history()

    return [
        event.activity_task_scheduled_event_attributes.activity_type.name
        for event in history.events
        if event.HasField(
            "activity_task_scheduled_event_attributes"
        )
    ]


# ایجاد Worker مشترک برای جلوگیری از ثبت تکراری Activityها
def create_test_worker(
    client,
    queue,
    activities,
    graph_activity,
):

    return Worker(
        client,
        task_queue=queue,
        workflows=[AgenticWorkflow],
        activities=[
            graph_activity,
            activities.save_freeze,
            activities.summarize_freeze,
            activities.set_project_status,
        ],
        max_concurrent_activities=1,
    )


# ساخت سرویس خلاصه‌ساز آزمایشی
@pytest.fixture
def mock_summarizer(monkeypatch):

    summary = ConflictSummarySchema(
        one_line_summary=(
            "اختلاف درباره آماده بودن نسخه برای انتشار"
        ),
        conflict_topic="انتشار نسخه جدید",
        agent_a_name="developer",
        agent_a_position=(
            "توسعه‌دهنده نسخه را آماده انتشار می‌داند."
        ),
        agent_b_name="tester",
        agent_b_position=(
            "تستر وجود یک ایراد جدی را گزارش کرده است."
        ),
    )

    mock_service = AsyncMock(
        return_value=summary
    )

    monkeypatch.setattr(
        "activities.summarize_conflict",
        mock_service,
    )

    return mock_service


# تست اول: فریز، خلاصه‌سازی خودکار و Resume
@pytest.mark.asyncio
async def test_workflow_freezes_and_resumes(
    project,
    monkeypatch,
    mock_summarizer,
):

    pool, project_id, _ = project

    client = await Client.connect(
        os.getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    )

    queue = f"freeze-test-{uuid4()}"

    activities = SnapshotActivities(pool)

    handles = []

    # فعالیت‌های مورد انتظار برای هر فریز
    expected = [
        "run_graph_activity",
        "save_freeze",
        "summarize_freeze",
    ]

    # ایجاد پروژه دوم برای بررسی اجرای هم‌زمان
    second_id = await pool.fetchval(
        """
        INSERT INTO projects(name, status)
        VALUES ('Second Workflow Test', 'Running')
        RETURNING id
        """
    )

    try:

        async with create_test_worker(
            client,
            queue,
            activities,
            run_graph_activity,
        ):

            try:

                # اجرای Workflow اول
                first = await client.start_workflow(
                    AgenticWorkflow.run,
                    args=[project_id, "Write a calculator"],
                    id=f"freeze-test-{uuid4()}",
                    task_queue=queue,
                )

                handles.append(first)

                # انتظار برای فریز اول
                frozen = await wait_for_freeze(first, 1)

                # دریافت Snapshot ذخیره‌شده
                row = await pool.fetchrow(
                    """
                    SELECT
                        p.status,
                        p.paused_at,
                        s.state_data,
                        s.workflow_run_id
                    FROM projects p
                    JOIN execution_states s
                        ON p.id = s.project_id
                    WHERE s.id = $1 AND p.id = $2
                    """,
                    frozen["snapshot_id"],
                    project_id,
                )

                assert row is not None

                assert row["status"] == "Waiting_for_Human"

                assert row["paused_at"] is not None

                assert (
                    row["workflow_run_id"]
                    == first.first_execution_run_id
                )

                saved_state = json.loads(
                    row["state_data"]
                )

                # بررسی حفظ شمارنده قبلی
                assert saved_state["iteration_count"] == 3

                print("\nPASS: Workflow 1 frozen")
                print("PASS: Checkpoint saved")
                print("Snapshot ID:", frozen["snapshot_id"])

                # بررسی خلاصه‌سازی خودکار
                assert "conflict_summary" in saved_state

                assert (
                    saved_state["conflict_summary"]
                    == mock_summarizer.return_value.model_dump()
                )

                mock_summarizer.assert_awaited_once()

                print("PASS: Summary generated automatically")
                print("PASS: Summary stored in JSONB")

                print(
                    "Summarizer calls:",
                    mock_summarizer.await_count,
                )

                print(
                    json.dumps(
                        saved_state["conflict_summary"],
                        ensure_ascii=False,
                        indent=2,
                    )
                )

                # بررسی ترتیب Activityها
                history = await scheduled_activities(first)

                assert history == expected

                print("PASS: Activity order verified")
                print("Activity history:", history)

                # بررسی عدم درخواست مجدد به LiteLLM
                litellm_requests = []

                original_send = httpx.AsyncClient.send

                async def monitor_litellm(
                    client,
                    request,
                    *args,
                    **kwargs,
                ):

                    if (
                        request.url.port == 4000
                        and request.url.path == "/chat/completions"
                    ):

                        litellm_requests.append(
                            str(request.url)
                        )

                        raise AssertionError(
                            "Unexpected LiteLLM request during freeze"
                        )

                    return await original_send(
                        client,
                        request,
                        *args,
                        **kwargs,
                    )

                with monkeypatch.context() as patch:

                    patch.setattr(
                        httpx.AsyncClient,
                        "send",
                        monitor_litellm,
                    )

                    # بررسی وضعیت Workflow در زمان انتظار
                    await asyncio.sleep(5)

                    current_state = await first.query(
                        AgenticWorkflow.freeze_status
                    )

                    assert current_state["frozen"] is True

                    assert (
                        current_state["phase"]
                        == "Waiting_for_Human"
                    )

                    assert (
                        await scheduled_activities(first)
                        == expected
                    )

                    assert len(litellm_requests) == 0

                    assert mock_summarizer.await_count == 1

                    print("PASS: Workflow remained frozen")
                    print("PASS: No additional activities scheduled")
                    print("PASS: LiteLLM requests during freeze: 0")
                    print("PASS: No repeated summarization")

                # اجرای پروژه دوم روی همان Worker
                second = await client.start_workflow(
                    AgenticWorkflow.run,
                    args=[
                        second_id,
                        "Write a second calculator",
                    ],
                    id=f"freeze-test-{uuid4()}",
                    task_queue=queue,
                )

                handles.append(second)

                second_frozen = await wait_for_freeze(
                    second,
                    1,
                )

                # بررسی خلاصه‌سازی مستقل پروژه دوم
                assert mock_summarizer.await_count == 2

                second_summary = await pool.fetchval(
                    """
                    SELECT state_data->'conflict_summary'
                    FROM execution_states
                    WHERE id = $1 AND project_id = $2
                    """,
                    second_frozen["snapshot_id"],
                    second_id,
                )

                assert second_summary is not None

                assert (
                    json.loads(second_summary)
                    == mock_summarizer.return_value.model_dump()
                )

                # بررسی عدم تغییر وضعیت پروژه اول
                assert await first.query(
                    AgenticWorkflow.freeze_status
                ) == frozen

                assert (
                    await scheduled_activities(first)
                    == expected
                )

                print("PASS: Second project ran independently")
                print("PASS: Second project summarized")
                print("PASS: First workflow remained idle")

                # ارسال تصمیم قدیمی
                await first.signal(
                    AgenticWorkflow.submit_mediation,
                    args=[0, "Old decision"],
                )

                # ارسال تصمیم معتبر
                await first.signal(
                    AgenticWorkflow.submit_mediation,
                    args=[1, "Fix the bug"],
                )

                # انتظار برای فریز مجدد پروژه اول
                again = await wait_for_freeze(first, 2)

                data = await pool.fetchval(
                    """
                    SELECT state_data
                    FROM execution_states
                    WHERE id = $1
                    """,
                    again["snapshot_id"],
                )

                state = json.loads(data)

                # بررسی تصمیم انسان
                assert (
                    state["mediation_decision"]
                    == "Fix the bug"
                )

                # بررسی ایجاد Snapshot جدید
                assert (
                    again["snapshot_id"]
                    != frozen["snapshot_id"]
                )

                # بررسی خلاصه فریز جدید
                assert "conflict_summary" in state

                assert (
                    state["conflict_summary"]
                    == mock_summarizer.return_value.model_dump()
                )

                # دو فریز پروژه اول و یک فریز پروژه دوم
                assert mock_summarizer.await_count == 3

                print("PASS: Valid signal received")
                print("PASS: Workflow resumed successfully")
                print("PASS: New checkpoint saved")
                print("PASS: New freeze summarized after resume")

                print(
                    "Total summarizer calls:",
                    mock_summarizer.await_count,
                )

                # بررسی ترتیب Activityها بعد از Resume
                final_history = await scheduled_activities(
                    first
                )

                assert final_history == expected + [
                    "set_project_status",
                    "run_graph_activity",
                    "save_freeze",
                    "summarize_freeze",
                ]

                print("PASS: Final activity history verified")

                print(
                    "Final activity history:",
                    final_history,
                )

            finally:

                # متوقف کردن Workflowهای آزمایشی
                for handle in handles:

                    description = await handle.describe()

                    if (
                        description.status
                        == WorkflowExecutionStatus.RUNNING
                    ):

                        await handle.terminate(
                            "Test cleanup"
                        )

    finally:

        # پاک‌سازی اطلاعات پروژه دوم
        await pool.execute(
            """
            DELETE FROM execution_states
            WHERE project_id = $1
            """,
            second_id,
        )

        await pool.execute(
            """
            DELETE FROM projects
            WHERE id = $1
            """,
            second_id,
        )


# تست دوم: تکمیل پروژه بدون فریز و خلاصه‌سازی
@pytest.mark.asyncio
async def test_approved_workflow_completes(
    project,
    mock_summarizer,
):

    pool, project_id, _ = project

    client = await Client.connect(
        os.getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    )

    queue = f"freeze-test-{uuid4()}"

    activities = SnapshotActivities(pool)

    # شبیه‌سازی گراف تاییدشده
    @activity.defn(name="run_graph_activity")
    async def approved_graph(prompt: str) -> dict:

        return {
            "status": "Completed",
            "is_approved": True,
        }

    async with create_test_worker(
        client,
        queue,
        activities,
        approved_graph,
    ):

        handle = await client.start_workflow(
            AgenticWorkflow.run,
            args=[project_id, "Approved project"],
            id=f"freeze-test-{uuid4()}",
            task_queue=queue,
        )

        try:

            result = await asyncio.wait_for(
                handle.result(),
                timeout=30,
            )

            # بررسی تکمیل Workflow
            assert result["status"] == "Completed"

            # بررسی وضعیت پروژه در دیتابیس
            status = await pool.fetchval(
                """
                SELECT status
                FROM projects
                WHERE id = $1
                """,
                project_id,
            )

            assert status == "Completed"

            # بررسی عدم ایجاد Snapshot
            snapshot_count = await pool.fetchval(
                """
                SELECT COUNT(*)
                FROM execution_states
                WHERE project_id = $1
                """,
                project_id,
            )

            assert snapshot_count == 0

            # بررسی عدم فراخوانی خلاصه‌ساز
            mock_summarizer.assert_not_awaited()

            # بررسی عدم اجرای Activityهای فریز
            history = await scheduled_activities(handle)

            assert history == [
                "run_graph_activity",
                "set_project_status",
            ]

            print("\nPASS: Approved workflow completed")
            print("PASS: No freeze occurred")
            print("PASS: No snapshot created")
            print("PASS: No unnecessary summarization")
            print("Summarizer calls: 0")

        finally:

            description = await handle.describe()

            if (
                description.status
                == WorkflowExecutionStatus.RUNNING
            ):

                await handle.terminate(
                    "Test cleanup"
                )