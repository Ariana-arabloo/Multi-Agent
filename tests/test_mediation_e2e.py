import asyncio
import json
import os
import socket

from contextlib import asynccontextmanager
from uuid import uuid4

import httpx
import pytest
import uvicorn

from temporalio import activity

from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
)

from temporalio.worker import Worker

from app.main import app

from activities import (
    SnapshotActivities,
    run_graph_activity,
)

from workflows import AgenticWorkflow

from tests.test_project_status import project  # noqa: F401

from tests.test_workflow_freezing import wait_for_freeze


# تصمیم دستی کاربر
MANUAL_DECISION = {
    "action": "manual_prompt",
    "manual_instruction": "Fix the authentication security bug",
}


# تصمیم پذیرش ریسک
RISK_DECISION = {
    "action": "accept_risk",
}


# اجرای یک سرور واقعی FastAPI روی پورت آزاد
@asynccontextmanager
async def live_api():

    with socket.socket() as sock:

        sock.bind(("127.0.0.1", 0))

        port = sock.getsockname()[1]

        config = uvicorn.Config(
            app,
            log_level="warning",
            access_log=False,
            lifespan="on",
            log_config=None,
        )

        server = uvicorn.Server(config)

        task = asyncio.create_task(
            server.serve(sockets=[sock])
        )

        try:

            # انتظار برای آماده شدن FastAPI
            async with asyncio.timeout(15):

                while not server.started:

                    if task.done():
                        await task

                        raise RuntimeError(
                            "FastAPI server did not start"
                        )

                    await asyncio.sleep(0.05)

            print("PASS: FastAPI server started")
            print("API Port:", port)

            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}",
                timeout=10,
                trust_env=False,
            ) as client:

                yield client

        finally:

            # خاموش کردن سرور بعد از تست
            server.should_exit = True

            await asyncio.wait_for(
                task,
                timeout=15,
            )


# دریافت وضعیت پروژه از دیتابیس
async def get_project_status(pool, project_id):

    return await pool.fetchval(
        """
        SELECT status
        FROM projects
        WHERE id=$1
        """,
        project_id,
    )


# دریافت اطلاعات Snapshot
async def get_snapshot(pool, snapshot_id):

    row = await pool.fetchrow(
        """
        SELECT
            id,
            project_id,
            workflow_id,
            workflow_run_id,
            freeze_seq,
            state_data
        FROM execution_states
        WHERE id=$1
        """,
        snapshot_id,
    )

    assert row is not None

    return {
        "id": row["id"],
        "project_id": row["project_id"],
        "workflow_id": row["workflow_id"],
        "workflow_run_id": row["workflow_run_id"],
        "freeze_seq": row["freeze_seq"],
        "state": json.loads(row["state_data"]),
    }


# تعداد تصمیم‌های ثبت‌شده برای پروژه
async def intervention_count(pool, project_id):

    return await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM human_interventions
        WHERE project_id=$1
        """,
        project_id,
    )


# انتظار برای ارسال موفق تصمیم به Temporal
async def wait_for_delivery(
    pool,
    intervention_id,
):

    async with asyncio.timeout(15):

        while True:

            row = await pool.fetchrow(
                """
                SELECT
                    id,
                    project_id,
                    execution_state_id,
                    decision,
                    status,
                    attempts
                FROM human_interventions
                WHERE id=$1
                """,
                intervention_id,
            )

            if row is not None and row["status"] == "sent":

                return {
                    "id": row["id"],
                    "project_id": row["project_id"],
                    "execution_state_id": row["execution_state_id"],
                    "decision": json.loads(row["decision"]),
                    "status": row["status"],
                    "attempts": row["attempts"],
                }

            await asyncio.sleep(0.1)


# ارسال درخواست HTTP داوری انسانی
async def submit_decision(
    http,
    project_id,
    snapshot_id,
    decision,
):

    response = await http.post(
        f"/api/v1/projects/{project_id}/mediate",
        json=decision,
        headers={
            "X-Execution-State-Id": str(snapshot_id),
        },
    )

    return response


# تست کامل چرخه فریز و بیدار شدن Workflow
@pytest.mark.asyncio
async def test_human_mediation_e2e(
    project,
    monkeypatch,
):

    pool, project_id, _ = project

    # استفاده از دیتابیس آزمایشی
    monkeypatch.setenv(
        "DATABASE_URL",
        os.environ["TEST_DATABASE_URL"],
    )

    monkeypatch.setenv(
        "MAX_ITERATIONS",
        "3",
    )

    # اتصال به Temporal واقعی
    client = await Client.connect(
        os.environ["TEMPORAL_ADDRESS"]
    )

    queue = f"mediation-e2e-{uuid4()}"

    workflow_id = f"project-e2e-{uuid4()}"

    activities = SnapshotActivities(pool)

    handle = None

    # ثبت وضعیت‌های واقعی پروژه برای بررسی تغییرات
    status_history = []

    # اجرای Activity اصلی و بررسی وضعیت ثبت‌شده در دیتابیس
    @activity.defn(name="set_project_status")
    async def observe_project_status(
        pid: int,
        status: str,
        snapshot_id: int | None,
    ) -> None:

        await activities.set_project_status(
            pid,
            status,
            snapshot_id,
        )

        stored_status = await get_project_status(
            pool,
            pid,
        )

        status_history.append(stored_status)

    print("\n--- HUMAN MEDIATION E2E TEST ---")
    print("Project ID:", project_id)
    print("Workflow ID:", workflow_id)

    try:

        # اجرای Worker واقعی Temporal
        async with Worker(
            client,
            task_queue=queue,
            workflows=[AgenticWorkflow],
            activities=[
                run_graph_activity,
                activities.save_freeze,
                observe_project_status,
            ],
        ):

            async with live_api() as http:

                # مرحله 1: بررسی وضعیت اولیه پروژه
                initial_status = await get_project_status(
                    pool,
                    project_id,
                )

                assert initial_status == "Running"

                print("PASS: Project created in Running state")

                # مرحله 2: ارسال درخواست روی پروژه غیرفریز
                not_frozen = await http.post(
                    f"/api/v1/projects/{project_id}/mediate",
                    json=RISK_DECISION,
                )

                assert not_frozen.status_code == 409

                assert await intervention_count(
                    pool,
                    project_id,
                ) == 0

                print("PASS: Non-frozen request rejected - HTTP 409")

                # مرحله 3: شروع Workflow
                handle = await client.start_workflow(
                    AgenticWorkflow.run,
                    args=[
                        project_id,
                        "Write a secure authentication system",
                    ],
                    id=workflow_id,
                    task_queue=queue,
                )

                print("PASS: Temporal workflow started")

                # مرحله 4: انتظار برای فریز اول
                first_freeze = await wait_for_freeze(
                    handle,
                    1,
                )

                assert first_freeze["frozen"] is True

                assert first_freeze["freeze_seq"] == 1

                assert first_freeze["decision_received"] is False

                first_snapshot_id = first_freeze["snapshot_id"]

                first_snapshot = await get_snapshot(
                    pool,
                    first_snapshot_id,
                )

                first_state = first_snapshot["state"]

                assert first_snapshot["project_id"] == project_id

                assert first_snapshot["workflow_id"] == workflow_id

                assert (
                    first_snapshot["workflow_run_id"]
                    == handle.first_execution_run_id
                )

                assert first_snapshot["freeze_seq"] == 1

                assert first_state["iteration_count"] == 3

                assert first_state["max_iterations"] == 3

                assert first_state["status"] == "Waiting_for_Human"

                assert first_state["stop_reason"] == (
                    "logical_deadlock_max_iterations"
                )

                assert await get_project_status(
                    pool,
                    project_id,
                ) == "Waiting_for_Human"

                print("\n--- FIRST FREEZE ---")
                print("PASS: Deadlock detected")
                print("PASS: Iteration count reached 3")
                print("PASS: Project is Waiting_for_Human")
                print("First Snapshot ID:", first_snapshot_id)

                # مرحله 5: ارسال دستور دستی از طریق API
                manual_response = await submit_decision(
                    http,
                    project_id,
                    first_snapshot_id,
                    MANUAL_DECISION,
                )

                assert manual_response.status_code == 202, (
                    manual_response.text
                )

                manual_result = manual_response.json()

                assert manual_result["status"] == "accepted"

                assert manual_result["project_id"] == project_id

                assert (
                    manual_result["execution_state_id"]
                    == first_snapshot_id
                )

                first_intervention_id = manual_result[
                    "intervention_id"
                ]

                print("\n--- MANUAL PROMPT ---")
                print("PASS: Manual prompt accepted - HTTP 202")
                print("Intervention ID:", first_intervention_id)

                # مرحله 6: بررسی ثبت تصمیم در PostgreSQL
                first_intervention = await wait_for_delivery(
                    pool,
                    first_intervention_id,
                )

                assert first_intervention["project_id"] == project_id

                assert (
                    first_intervention["execution_state_id"]
                    == first_snapshot_id
                )

                assert first_intervention["decision"] == MANUAL_DECISION

                assert first_intervention["status"] == "sent"

                assert first_intervention["attempts"] >= 1

                print("PASS: Manual decision saved in PostgreSQL")
                print("PASS: Temporal signal delivered")

                # مرحله 7: انتظار برای اجرای مجدد عامل‌ها
                second_freeze = await wait_for_freeze(
                    handle,
                    2,
                )

                assert second_freeze["frozen"] is True

                assert second_freeze["freeze_seq"] == 2

                second_snapshot_id = second_freeze["snapshot_id"]

                assert second_snapshot_id != first_snapshot_id

                second_snapshot = await get_snapshot(
                    pool,
                    second_snapshot_id,
                )

                second_state = second_snapshot["state"]

                # ادامه همان Workflow و همان Run
                assert (
                    second_snapshot["workflow_id"]
                    == first_snapshot["workflow_id"]
                )

                assert (
                    second_snapshot["workflow_run_id"]
                    == first_snapshot["workflow_run_id"]
                )

                assert second_snapshot["freeze_seq"] == 2

                assert second_state["mediation_decision"] == MANUAL_DECISION

                assert "Running" in status_history

                print("PASS: Same workflow resumed")
                print("PASS: Project returned to Running")
                print("PASS: Decision injected into GraphState")

                # مرحله 8: بررسی حفظ پیام‌های قبلی
                old_messages = first_state["messages"]

                new_messages = second_state["messages"]

                assert new_messages[:len(old_messages)] == old_messages

                print("PASS: Previous messages preserved")

                # مرحله 9: بررسی اضافه شدن پیام انسانی
                human_message = new_messages[
                    len(old_messages)
                ]

                assert human_message["type"] == "human"

                assert (
                    human_message["data"]["content"]
                    == MANUAL_DECISION["manual_instruction"]
                )

                print("PASS: Human instruction added")

                # مرحله 10: بررسی خروجی جدید عامل‌ها
                agent_messages = new_messages[
                    len(old_messages) + 1:
                ]

                assert len(agent_messages) == 6

                assert all(
                    message["type"] == "ai"
                    for message in agent_messages
                )

                assert all(
                    message["data"]["content"]
                    for message in agent_messages
                )

                print("PASS: New agent outputs received")
                print("New AI messages:", len(agent_messages))

                # بررسی اجرای یک چرخه جدید سه‌مرحله‌ای
                assert second_state["iteration_count"] == 3

                assert (
                    len(second_state["conflicts"])
                    == len(first_state["conflicts"]) + 3
                )

                old_history_size = len(first_state["history"])

                new_history = second_state["history"][
                    old_history_size:
                ]

                assert new_history == [
                    "developer",
                    "tester",
                    "developer",
                    "tester",
                    "developer",
                    "tester",
                    "human_mediation",
                ]

                print("PASS: New iteration cycle completed")

                print("\n--- SECOND FREEZE ---")
                print("Second Snapshot ID:", second_snapshot_id)

                assert await get_project_status(
                    pool,
                    project_id,
                ) == "Waiting_for_Human"

                # مرحله 11: ارسال مجدد تصمیم فریز اول
                duplicate_response = await submit_decision(
                    http,
                    project_id,
                    first_snapshot_id,
                    MANUAL_DECISION,
                )

                assert duplicate_response.status_code == 409

                assert await intervention_count(
                    pool,
                    project_id,
                ) == 1

                print("PASS: Stale duplicate rejected - HTTP 409")

                # اطمینان از اینکه Workflow هنوز منتظر تصمیم است
                current_freeze = await handle.query(
                    AgenticWorkflow.freeze_status
                )

                assert current_freeze["frozen"] is True

                assert current_freeze["freeze_seq"] == 2

                assert current_freeze["decision_received"] is False

                print("PASS: Invalid request did not resume workflow")

                # مرحله 12: ارسال تصمیم پذیرش ریسک
                risk_response = await submit_decision(
                    http,
                    project_id,
                    second_snapshot_id,
                    RISK_DECISION,
                )

                assert risk_response.status_code == 202, (
                    risk_response.text
                )

                risk_result = risk_response.json()

                assert risk_result["status"] == "accepted"

                assert (
                    risk_result["execution_state_id"]
                    == second_snapshot_id
                )

                second_intervention_id = risk_result[
                    "intervention_id"
                ]

                assert (
                    second_intervention_id
                    != first_intervention_id
                )

                print("\n--- ACCEPT RISK ---")
                print("PASS: Accept risk accepted - HTTP 202")
                print("Intervention ID:", second_intervention_id)

                # بررسی ثبت تصمیم دوم
                second_intervention = await wait_for_delivery(
                    pool,
                    second_intervention_id,
                )

                assert (
                    second_intervention["execution_state_id"]
                    == second_snapshot_id
                )

                assert (
                    second_intervention["project_id"]
                    == project_id
                )

                assert second_intervention["decision"] == RISK_DECISION

                assert second_intervention["status"] == "sent"

                print("PASS: Risk decision saved in PostgreSQL")
                print("PASS: Second Temporal signal delivered")

                # مرحله 13: دریافت نتیجه نهایی Workflow
                result = await asyncio.wait_for(
                    handle.result(),
                    timeout=30,
                )

                assert result["status"] == "Completed"

                assert result["iteration_count"] == 0

                assert result["mediation_decision"] == RISK_DECISION

                assert result["history"][-1] == "accept_risk"

                assert result["is_approved"] is False

                print("PASS: Workflow completed")
                print("PASS: Iteration counter reset to zero")

                # بررسی وضعیت‌های ثبت‌شده در دیتابیس
                assert status_history == [
                    "Running",
                    "Running",
                    "Completed",
                ]

                print("PASS: Project status transitions verified")

                # مرحله 14: بررسی وضعیت نهایی PostgreSQL
                final_status = await get_project_status(
                    pool,
                    project_id,
                )

                assert final_status == "Completed"

                total_interventions = await intervention_count(
                    pool,
                    project_id,
                )

                assert total_interventions == 2

                snapshot_count = await pool.fetchval(
                    """
                    SELECT COUNT(*)
                    FROM execution_states
                    WHERE project_id=$1
                    """,
                    project_id,
                )

                assert snapshot_count == 2

                print("PASS: Exactly two interventions saved")
                print("PASS: Exactly two snapshots saved")

                # مرحله 15: ارسال درخواست روی پروژه تکمیل‌شده
                completed_response = await submit_decision(
                    http,
                    project_id,
                    second_snapshot_id,
                    RISK_DECISION,
                )

                assert completed_response.status_code == 409

                assert await intervention_count(
                    pool,
                    project_id,
                ) == 2

                print("PASS: Completed project rejected - HTTP 409")

                # بررسی وضعیت نهایی در Temporal
                description = await handle.describe()

                assert (
                    description.status
                    == WorkflowExecutionStatus.COMPLETED
                )

                print("\n--- E2E TEST SUMMARY ---")
                print("Manual Prompt: PASSED")
                print("Accept Risk: PASSED")
                print("Duplicate Request: REJECTED")
                print("Non-Frozen Project: REJECTED")
                print("Snapshots:", snapshot_count)
                print("Interventions:", total_interventions)
                print("New Agent Messages:", len(agent_messages))
                print("Final Iteration Count:", result["iteration_count"])
                print("Final Project Status:", final_status)
                print("Temporal Status: COMPLETED")
                print("E2E RESULT: SUCCESS")

    finally:

        # جلوگیری از باقی ماندن Workflow آزمایشی
        if handle is not None:

            description = await handle.describe()

            if description.status == WorkflowExecutionStatus.RUNNING:

                await handle.terminate(
                    "E2E test cleanup"
                )

        # حذف تصمیم‌های آزمایشی پیش از پاک‌سازی پروژه
        await pool.execute(
            """
            DELETE FROM human_interventions
            WHERE project_id=$1
            """,
            project_id,
        )