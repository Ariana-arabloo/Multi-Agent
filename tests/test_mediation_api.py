import asyncio
import json
import os

from uuid import uuid4

from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio

from httpx import ASGITransport, AsyncClient

from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
)

from temporalio.worker import Worker

from app.main import app
from app.mediation_api import deliver_one
from app.snapshots import save_snapshot

from activities import (
    SnapshotActivities,
    run_graph_activity,
)

from workflows import AgenticWorkflow

from tests.test_project_status import project  # noqa: F401

from tests.test_workflow_freezing import wait_for_freeze


RISK = {
    "action": "accept_risk",
}

MANUAL = {
    "action": "manual_prompt",
    "manual_instruction": "Fix the security bug",
}


# آماده‌سازی API و دیتابیس آزمایشی
@pytest_asyncio.fixture
async def api(project, monkeypatch):

    pool, project_id, run_id = project

    monkeypatch.setattr(
        app.state,
        "mediation_pool",
        pool,
        raising=False,
    )

    monkeypatch.setattr(
        app.state,
        "mediation_wake",
        asyncio.Event(),
        raising=False,
    )

    url = f"/api/v1/projects/{project_id}/mediate"

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:

        try:

            yield client, pool, project_id, run_id, url

        finally:

            await pool.execute(
                """
                DELETE FROM human_interventions
                WHERE project_id=$1
                """,
                project_id,
            )


# ساخت Snapshot آزمایشی مطابق ساختار واقعی تعارض
async def freeze(
    pool,
    project_id,
    run_id,
    seq=1,
):

    # شبیه‌سازی وضعیت گراف هنگام بن‌بست
    state = {
        "messages": [],
        "iteration_count": 3,
        "max_iterations": 3,
        "status": "human_mediation",
        "source_node": "1",
        "target_node": "3",
        "stop_reason": "logical_deadlock_max_iterations",
    }

    # ذخیره Snapshot و انتشار رویداد ACTION_REQUIRED
    return await save_snapshot(
        pool,
        project_id,
        run_id,
        seq,
        state,
        workflow_id=f"mediation-{project_id}",
    )

# 1. پروژه ناموجود
@pytest.mark.asyncio
async def test_unknown_project(api):

    client, *_ = api

    response = await client.post(
        "/api/v1/projects/2147483647/mediate",
        json=RISK,
    )

    assert response.status_code == 404


# 2. پروژه در وضعیت Running
@pytest.mark.asyncio
async def test_running_project(api):

    client, pool, project_id, _, url = api

    response = await client.post(
        url,
        json=RISK,
    )

    assert response.status_code == 409

    count = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM human_interventions
        WHERE project_id=$1
        """,
        project_id,
    )

    assert count == 0


# 3 تا 5. بررسی ورودی‌های نامعتبر
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {
            "action": "manual_prompt",
            "manual_instruction": "   ",
        },
        {
            "action": "force_agent",
            "target_agent": "unknown",
        },
        {
            "action": "invalid",
        },
    ],
)
async def test_invalid_input(api, body):

    client, _, _, _, url = api

    response = await client.post(
        url,
        json=body,
    )

    assert response.status_code == 422


# 6. Snapshot بدون Workflow ID
@pytest.mark.asyncio
async def test_missing_workflow_id(api):

    client, pool, project_id, run_id, url = api

    await save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        {"messages": []},
    )

    response = await client.post(
        url,
        json=RISK,
    )

    assert response.status_code == 409


# 7. ارسال تصمیم برای Snapshot قدیمی
@pytest.mark.asyncio
async def test_stale_snapshot(api):

    client, pool, project_id, run_id, url = api

    old_snapshot = await freeze(
        pool,
        project_id,
        run_id,
    )

    await freeze(
        pool,
        project_id,
        run_id,
        2,
    )

    response = await client.post(
        url,
        json=RISK,
        headers={
            "X-Execution-State-Id": str(old_snapshot),
        },
    )

    assert response.status_code == 409


# 8. جلوگیری از ثبت دو درخواست هم‌زمان
@pytest.mark.asyncio
async def test_concurrent_decisions(api):

    client, pool, project_id, run_id, url = api

    await freeze(
        pool,
        project_id,
        run_id,
    )

    results = await asyncio.gather(
        client.post(url, json=RISK),
        client.post(url, json=MANUAL),
    )

    status_codes = sorted(
        response.status_code
        for response in results
    )

    assert status_codes == [202, 409]

    count = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM human_interventions
        WHERE project_id=$1
        """,
        project_id,
    )

    assert count == 1


# 9 تا 11. بررسی سه تصمیم معتبر و ارسال Signal
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        MANUAL,
        RISK,
        {
            "action": "force_agent",
            "target_agent": "developer_agent",
        },
    ],
)
async def test_valid_decision(api, body):

    client, pool, project_id, run_id, url = api

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
        2,
    )

    response = await client.post(
        url,
        json=body,
        headers={
            "X-Execution-State-Id": str(snapshot_id),
        },
    )

    assert response.status_code == 202

    result = response.json()

    assert result["project_id"] == project_id
    assert result["execution_state_id"] == snapshot_id
    assert result["status"] == "accepted"

    intervention_id = result["intervention_id"]

    row = await pool.fetchrow(
        """
        SELECT *
        FROM human_interventions
        WHERE id=$1
        """,
        intervention_id,
    )

    assert row["execution_state_id"] == snapshot_id
    assert row["project_id"] == project_id
    assert row["status"] == "pending"
    assert json.loads(row["decision"]) == body

    assert app.state.mediation_wake.is_set()

    # شبیه‌سازی Temporal Client
    temporal = Mock()

    signal = AsyncMock()

    temporal.get_workflow_handle.return_value.signal = signal

    assert await deliver_one(pool, temporal)

    temporal.get_workflow_handle.assert_called_once_with(
        f"mediation-{project_id}",
        run_id=run_id,
    )

    signal.assert_awaited_once_with(
        AgenticWorkflow.submit_mediation,
        args=[2, body],
    )

    status = await pool.fetchval(
        """
        SELECT status
        FROM human_interventions
        WHERE id=$1
        """,
        intervention_id,
    )

    assert status == "sent"

    # درخواست تکراری
    duplicate = await client.post(
        url,
        json=body,
    )

    assert duplicate.status_code == 409


# 12. تلاش مجدد بعد از قطع ارتباط Temporal
@pytest.mark.asyncio
async def test_retry_after_temporal_error(api):

    client, pool, project_id, run_id, url = api

    await freeze(
        pool,
        project_id,
        run_id,
    )

    response = await client.post(
        url,
        json=RISK,
    )

    intervention_id = response.json()["intervention_id"]

    temporal = Mock()

    signal = AsyncMock(
        side_effect=[
            TimeoutError(),
            None,
        ]
    )

    temporal.get_workflow_handle.return_value.signal = signal

    await deliver_one(pool, temporal)

    status = await pool.fetchval(
        """
        SELECT status
        FROM human_interventions
        WHERE id=$1
        """,
        intervention_id,
    )

    assert status == "pending"

    # آماده‌سازی تلاش مجدد بدون انتظار 30 ثانیه
    await pool.execute(
        """
        UPDATE human_interventions
        SET next_attempt_at=NOW()
        WHERE id=$1
        """,
        intervention_id,
    )

    await deliver_one(pool, temporal)

    assert signal.await_count == 2

    final_status = await pool.fetchval(
        """
        SELECT status
        FROM human_interventions
        WHERE id=$1
        """,
        intervention_id,
    )

    assert final_status == "sent"


# 13. تست واقعی HTTP و Temporal
@pytest.mark.asyncio
async def test_real_signal_from_http(
    project,
    monkeypatch,
):

    pool, project_id, _ = project

    monkeypatch.setenv(
        "DATABASE_URL",
        os.environ["TEST_DATABASE_URL"],
    )

    client = await Client.connect(
        os.environ["TEMPORAL_ADDRESS"]
    )

    queue = f"api-mediation-{uuid4()}"

    activities = SnapshotActivities(pool)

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

        handle = await client.start_workflow(
            AgenticWorkflow.run,
            args=[project_id, "Write a calculator"],
            id=queue,
            task_queue=queue,
        )

        try:

            print("\n--- HUMAN MEDIATION API TEST ---")

            frozen = await wait_for_freeze(
                handle,
                1,
            )

            snapshot_id = frozen["snapshot_id"]

            print("PASS: Workflow frozen")
            print("Project ID:", project_id)
            print("Snapshot ID:", snapshot_id)

            workflow_id = await pool.fetchval(
                """
                SELECT workflow_id
                FROM execution_states
                WHERE id=$1
                """,
                snapshot_id,
            )

            assert workflow_id == handle.id

            print("PASS: Workflow ID stored correctly")

            async with app.router.lifespan_context(app):

                async with AsyncClient(
                    transport=ASGITransport(app=app),
                    base_url="http://test",
                ) as http:

                    url = (
                        f"/api/v1/projects/{project_id}/mediate"
                    )

                    response = await http.post(
                        url,
                        json=RISK,
                        headers={
                            "X-Execution-State-Id": str(snapshot_id),
                        },
                    )

                    assert response.status_code == 202, response.text

                    print("PASS: HTTP 202 Accepted")

                    intervention_id = response.json()[
                        "intervention_id"
                    ]

                    print("Intervention ID:", intervention_id)

                    result = await asyncio.wait_for(
                        handle.result(),
                        timeout=30,
                    )

                    assert result["mediation_decision"] == RISK

                    assert result["iteration_count"] == 0

                    assert result["status"] == "Completed"

                    print("PASS: Workflow resumed")
                    print("PASS: Decision applied to GraphState")
                    print("PASS: Iteration counter reset")

                    project_status = await pool.fetchval(
                        """
                        SELECT status
                        FROM projects
                        WHERE id=$1
                        """,
                        project_id,
                    )

                    assert project_status == "Completed"

                    async with asyncio.timeout(5):

                        while True:

                            delivery_status = await pool.fetchval(
                                """
                                SELECT status
                                FROM human_interventions
                                WHERE id=$1
                                  AND execution_state_id=$2
                                """,
                                intervention_id,
                                snapshot_id,
                            )

                            if delivery_status == "sent":
                                break

                            await asyncio.sleep(0.1)

                    print("PASS: Intervention saved in PostgreSQL")
                    print("PASS: Temporal Signal delivered")
                    print("Final status:", project_status)

        finally:

            description = await handle.describe()

            if description.status == WorkflowExecutionStatus.RUNNING:

                await handle.terminate("Test cleanup")

            await pool.execute(
                """
                DELETE FROM human_interventions
                WHERE project_id=$1
                """,
                project_id,
            )