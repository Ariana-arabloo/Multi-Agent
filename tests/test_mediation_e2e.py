import asyncio
import json
import os
import socket

from contextlib import asynccontextmanager
from datetime import datetime
from uuid import uuid4

import httpx
import pytest
import uvicorn

from temporalio import activity
from temporalio.client import Client, WorkflowExecutionStatus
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


# تنظیمات تست SSE
SSE_TIMEOUT = 15
EXPECTED_SOURCE_NODE = "1"
EXPECTED_TARGET_NODE = "3"


# دریافت رویداد از SSE و نادیده گرفتن Ping
async def read_sse_event(
    lines,
    expected_type,
    project_id,
    timeout=SSE_TIMEOUT,
):

    data = []

    try:

        async with asyncio.timeout(timeout):

            async for line in lines:

                # دریافت محتوای پیام
                if line.startswith("data:"):

                    data.append(
                        line.removeprefix("data:").lstrip()
                    )

                # پایان یک رویداد SSE
                elif not line and data:

                    event = json.loads("\n".join(data))

                    assert isinstance(event, dict)

                    # بررسی نوع رویداد و ترتیب دریافت
                    assert event.get("type") == expected_type, (
                        f"Expected {expected_type}, "
                        f"received {event!r}"
                    )

                    # بررسی تعلق رویداد به پروژه
                    assert str(event["project_id"]) == str(
                        project_id
                    )

                    return event

    except TimeoutError:

        pytest.fail(
            f"Timeout waiting for {expected_type} "
            f"for project {project_id}"
        )

    pytest.fail(
        f"SSE connection closed before {expected_type}"
    )


# ایجاد اتصال SSE برای پروژه آزمایشی
@asynccontextmanager
async def project_stream(http, project_id):

    async with http.stream(
        "GET",
        f"/api/v1/projects/{project_id}/stream",
        timeout=httpx.Timeout(10, read=20),
    ) as stream:

        # بررسی موفقیت اتصال
        assert stream.status_code == 200

        assert (
            stream.headers["content-type"].split(";")[0]
            == "text/event-stream"
        )

        lines = stream.aiter_lines()

        # انتظار برای اتصال کامل
        connected = await read_sse_event(
            lines,
            "CONNECTED",
            project_id,
        )

        assert connected["status"] == "connected"

        print("PASS: SSE connected")

        yield lines


# اعتبارسنجی عمومی رویدادهای توقف و ازسرگیری
async def expect_transition(
    lines,
    project_id,
    snapshot_id,
    *,
    frozen_state=None,
):

    waiting = frozen_state is not None

    event_type = (
        "ACTION_REQUIRED"
        if waiting
        else "RESUMED"
    )

    expected_status = (
        "Waiting_for_Human"
        if waiting
        else "Running"
    )

    event = await read_sse_event(
        lines,
        event_type,
        project_id,
    )

    # بررسی شناسه پروژه
    assert event["project_id"] == project_id

    # بررسی شناسه وضعیت اجرای پروژه
    assert event["execution_state_id"] == snapshot_id

    # بررسی وضعیت پروژه
    assert event["status"] == expected_status

    # اعتبارسنجی زمان رویداد
    timestamp = datetime.fromisoformat(
        event["timestamp"]
    )

    assert timestamp.utcoffset() is not None

    # بررسی اطلاعات اختصاصی تعارض
    if waiting:

        assert frozen_state["status"] == "Waiting_for_Human"

        assert event["reason"] == frozen_state["stop_reason"]

        assert event["reason"] == (
            "logical_deadlock_max_iterations"
        )

        # بررسی شناسه گره‌های درگیر
        for key in ("source_node", "target_node"):

            assert isinstance(event[key], str)

            assert event[key].strip()

            # تطبیق اطلاعات رویداد با Snapshot
            assert event[key] == frozen_state[key]

        # بررسی یال فعلی React Flow
        assert event["source_node"] == EXPECTED_SOURCE_NODE
        assert event["target_node"] == EXPECTED_TARGET_NODE

    print(
        f"PASS: {event_type} received "
        f"(snapshot {snapshot_id})"
    )

    return event


# اجرای سرور واقعی FastAPI روی یک پورت آزاد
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
        WHERE id = $1
        """,
        project_id,
    )


# دریافت Snapshot از دیتابیس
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
        WHERE id = $1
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
        WHERE project_id = $1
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
                WHERE id = $1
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


# ارسال درخواست داوری انسانی
async def submit_decision(
    http,
    project_id,
    snapshot_id,
    decision,
):

    return await http.post(
        f"/api/v1/projects/{project_id}/mediate",
        json=decision,
        headers={
            "X-Execution-State-Id": str(snapshot_id),
        },
    )


# بررسی ثبت و ارسال موفق تصمیم داوری
async def assert_delivery(
    pool,
    intervention_id,
    project_id,
    snapshot_id,
    decision,
):

    intervention = await wait_for_delivery(
        pool,
        intervention_id,
    )

    assert intervention["project_id"] == project_id

    assert (
        intervention["execution_state_id"]
        == snapshot_id
    )

    assert intervention["decision"] == decision

    assert intervention["status"] == "sent"

    assert intervention["attempts"] >= 1

    return intervention


# تست کامل چرخه داوری انسانی، فریز و رویدادهای SSE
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

    # تنظیم حداکثر تعداد تکرار عامل‌ها
    monkeypatch.setenv(
        "MAX_ITERATIONS",
        "3",
    )

    # اتصال به Temporal
    client = await Client.connect(
        os.environ["TEMPORAL_ADDRESS"]
    )

    # ایجاد صف اختصاصی برای تست
    queue = f"mediation-e2e-{uuid4()}"

    # ایجاد شناسه یکتای Workflow
    workflow_id = f"project-e2e-{uuid4()}"

    activities = SnapshotActivities(pool)

    handle = None

    # نگهداری تاریخچه تغییر وضعیت پروژه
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

    print("\n--- HUMAN MEDIATION AND SSE E2E TEST ---")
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

            # راه‌اندازی FastAPI و اتصال به SSE
            async with (
                live_api() as http,
                project_stream(http, project_id) as lines,
            ):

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

                print(
                    "PASS: Non-frozen request rejected - HTTP 409"
                )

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

                assert first_snapshot_id is not None

                first_snapshot = await get_snapshot(
                    pool,
                    first_snapshot_id,
                )

                first_state = first_snapshot["state"]

                # بررسی اطلاعات Snapshot اول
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

                # مرحله 5: بررسی اولین رویداد ACTION_REQUIRED
                await expect_transition(
                    lines,
                    project_id,
                    first_snapshot_id,
                    frozen_state=first_state,
                )

                # مرحله 6: ارسال دستور دستی از طریق API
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

                # مرحله 7: بررسی ثبت تصمیم در PostgreSQL
                await assert_delivery(
                    pool,
                    first_intervention_id,
                    project_id,
                    first_snapshot_id,
                    MANUAL_DECISION,
                )

                print("PASS: Manual decision saved in PostgreSQL")
                print("PASS: Temporal signal delivered")

                # مرحله 8: بررسی اولین رویداد RESUMED
                await expect_transition(
                    lines,
                    project_id,
                    first_snapshot_id,
                )

                # مرحله 9: انتظار برای اجرای مجدد عامل‌ها
                second_freeze = await wait_for_freeze(
                    handle,
                    2,
                )

                assert second_freeze["frozen"] is True

                assert second_freeze["freeze_seq"] == 2

                assert second_freeze["decision_received"] is False

                second_snapshot_id = second_freeze["snapshot_id"]

                assert second_snapshot_id is not None

                assert second_snapshot_id != first_snapshot_id

                second_snapshot = await get_snapshot(
                    pool,
                    second_snapshot_id,
                )

                second_state = second_snapshot["state"]

                # بررسی ادامه همان Workflow
                assert second_snapshot["project_id"] == project_id

                assert (
                    second_snapshot["workflow_id"]
                    == first_snapshot["workflow_id"]
                )

                assert (
                    second_snapshot["workflow_run_id"]
                    == first_snapshot["workflow_run_id"]
                )

                assert second_snapshot["freeze_seq"] == 2

                assert (
                    second_state["mediation_decision"]
                    == MANUAL_DECISION
                )

                assert "Running" in status_history

                print("PASS: Same workflow resumed")
                print("PASS: Project returned to Running")
                print("PASS: Decision injected into GraphState")

                # مرحله 10: بررسی رویداد ACTION_REQUIRED دوم
                await expect_transition(
                    lines,
                    project_id,
                    second_snapshot_id,
                    frozen_state=second_state,
                )

                # مرحله 11: بررسی حفظ پیام‌های قبلی
                old_messages = first_state["messages"]

                new_messages = second_state["messages"]

                assert (
                    new_messages[:len(old_messages)]
                    == old_messages
                )

                print("PASS: Previous messages preserved")

                # بررسی اضافه شدن پیام انسانی
                human_message = new_messages[
                    len(old_messages)
                ]

                assert human_message["type"] == "human"

                assert (
                    human_message["data"]["content"]
                    == MANUAL_DECISION["manual_instruction"]
                )

                print("PASS: Human instruction added")

                # مرحله 12: بررسی خروجی جدید عامل‌ها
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

                # مرحله 13: ارسال مجدد تصمیم فریز اول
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

                # بررسی باقی ماندن Workflow در وضعیت انتظار
                current_freeze = await handle.query(
                    AgenticWorkflow.freeze_status
                )

                assert current_freeze["frozen"] is True

                assert current_freeze["freeze_seq"] == 2

                assert (
                    current_freeze["decision_received"] is False
                )

                print("PASS: Invalid request did not resume workflow")

                # مرحله 14: ارسال تصمیم پذیرش ریسک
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

                assert risk_result["project_id"] == project_id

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
                await assert_delivery(
                    pool,
                    second_intervention_id,
                    project_id,
                    second_snapshot_id,
                    RISK_DECISION,
                )

                print("PASS: Risk decision saved in PostgreSQL")
                print("PASS: Second Temporal signal delivered")

                # مرحله 15: بررسی دومین رویداد RESUMED
                await expect_transition(
                    lines,
                    project_id,
                    second_snapshot_id,
                )

                print("PASS: SSE event sequence verified")

                # مرحله 16: دریافت نتیجه نهایی Workflow
                result = await asyncio.wait_for(
                    handle.result(),
                    timeout=30,
                )

                assert result["status"] == "Completed"

                assert result["iteration_count"] == 0

                assert (
                    result["mediation_decision"]
                    == RISK_DECISION
                )

                assert result["history"][-1] == "accept_risk"

                assert result["is_approved"] is False

                print("PASS: Workflow completed")
                print("PASS: Iteration counter reset to zero")

                # بررسی ترتیب تغییر وضعیت پروژه
                assert status_history == [
                    "Running",
                    "Running",
                    "Completed",
                ]

                print("PASS: Project status transitions verified")

                # مرحله 17: بررسی وضعیت نهایی PostgreSQL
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
                    WHERE project_id = $1
                    """,
                    project_id,
                )

                assert snapshot_count == 2

                print("PASS: Exactly two interventions saved")
                print("PASS: Exactly two snapshots saved")

                # مرحله 18: ارسال درخواست روی پروژه تکمیل‌شده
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

                print(
                    "PASS: Completed project rejected - HTTP 409"
                )

                # بررسی وضعیت نهایی در Temporal
                description = await handle.describe()

                assert (
                    description.status
                    == WorkflowExecutionStatus.COMPLETED
                )

                # گزارش نهایی تست
                print("\n--- E2E TEST SUMMARY ---")

                print("Manual Prompt: PASSED")
                print("Accept Risk: PASSED")
                print("Duplicate Request: REJECTED")
                print("Non-Frozen Project: REJECTED")

                print("SSE Connection: PASSED")
                print("First ACTION_REQUIRED: PASSED")
                print("First RESUMED: PASSED")
                print("Second ACTION_REQUIRED: PASSED")
                print("Second RESUMED: PASSED")
                print("SSE Event Sequence: PASSED")

                print("Snapshots:", snapshot_count)

                print(
                    "Interventions:",
                    total_interventions,
                )

                print(
                    "New Agent Messages:",
                    len(agent_messages),
                )

                print(
                    "Final Iteration Count:",
                    result["iteration_count"],
                )

                print("Final Project Status:", final_status)
                print("Temporal Status: COMPLETED")

                print("E2E RESULT: SUCCESS")

    finally:

        # جلوگیری از باقی ماندن Workflow آزمایشی
        try:

            if handle is not None:

                description = await handle.describe()

                if (
                    description.status
                    == WorkflowExecutionStatus.RUNNING
                ):

                    await handle.terminate(
                        "E2E test cleanup"
                    )

        finally:

            # حذف تصمیم‌های آزمایشی
            await pool.execute(
                """
                DELETE FROM human_interventions
                WHERE project_id = $1
                """,
                project_id,
            )