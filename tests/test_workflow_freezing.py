import asyncio
import json
import os
import httpx

from uuid import uuid4

import pytest

from temporalio import activity
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.worker import Worker

from activities import SnapshotActivities, run_graph_activity
from workflows import AgenticWorkflow
from tests.test_project_status import project  # noqa: F401


async def wait_for_freeze(handle, seq):

    async with asyncio.timeout(30):

        while True:

            result = await handle.query(
                AgenticWorkflow.freeze_status
            )

            if result["frozen"] and result["freeze_seq"] == seq:
                return result

            await asyncio.sleep(0.2)


async def scheduled_activities(handle):

    history = await handle.fetch_history()

    return [
        event.activity_task_scheduled_event_attributes.activity_type.name
        for event in history.events
        if event.HasField(
            "activity_task_scheduled_event_attributes"
        )
    ]


@pytest.mark.asyncio
async def test_workflow_freezes_and_resumes(project, monkeypatch):

    pool, project_id, _ = project

    client = await Client.connect(
        os.getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    )

    queue = f"freeze-test-{uuid4()}"
    activities = SnapshotActivities(pool)
    handles = []

    second_id = await pool.fetchval(
        """
        INSERT INTO projects(name, status)
        VALUES ('Second Workflow Test', 'Running')
        RETURNING id
        """
    )

    try:

        async with Worker(
            client,
            task_queue=queue,
            workflows=[AgenticWorkflow],
            activities=[
                run_graph_activity,
                activities.save_freeze,
                activities.set_project_status,
            ],
            max_concurrent_activities=1,
        ):

            try:

                first = await client.start_workflow(
                    AgenticWorkflow.run,
                    args=[project_id, "Write a calculator"],
                    id=f"freeze-test-{uuid4()}",
                    task_queue=queue,
                )

                handles.append(first)

                frozen = await wait_for_freeze(first, 1)

                row = await pool.fetchrow(
                    """
                    SELECT p.status, p.paused_at,
                           s.state_data, s.workflow_run_id
                    FROM projects p
                    JOIN execution_states s
                    ON p.id=s.project_id
                    WHERE s.id=$1 AND p.id=$2
                    """,
                    frozen["snapshot_id"],
                    project_id,
                )

                assert row["status"] == "Waiting_for_Human"
                assert row["paused_at"] is not None
                assert row["workflow_run_id"] == first.first_execution_run_id

                assert json.loads(row["state_data"])["iteration_count"] == 3

                expected = [
                    "run_graph_activity",
                    "save_freeze",
                ]

                assert await scheduled_activities(first) == expected

                print("PASS: Workflow 1 frozen and checkpoint saved")
                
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
                        litellm_requests.append(str(request.url))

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

                    await asyncio.sleep(5)

                    current_state = await first.query(
                        AgenticWorkflow.freeze_status
                    )

                    assert current_state["frozen"] is True
                    assert current_state["phase"] == "Waiting_for_Human"

                    assert await scheduled_activities(first) == expected

                    assert len(litellm_requests) == 0

                    print("PASS: Workflow remained frozen.")
                    print("PASS: No additional activities scheduled.")
                    print("PASS: LiteLLM requests during freeze: 0")

                # اجرای پروژه دوم روی همان Worker
                second = await client.start_workflow(
                    AgenticWorkflow.run,
                    args=[second_id, "Write a second calculator"],
                    id=f"freeze-test-{uuid4()}",
                    task_queue=queue,
                )

                handles.append(second)

                await wait_for_freeze(second, 1)

                assert await first.query(
                    AgenticWorkflow.freeze_status
                ) == frozen

                assert await scheduled_activities(first) == expected

                print("PASS: Second project ran; first workflow remained idle")

                # ارسال تصمیم قدیمی و سپس تصمیم معتبر
                await first.signal(
                    AgenticWorkflow.submit_mediation,
                    args=[0, "Old decision"],
                )

                await first.signal(
                    AgenticWorkflow.submit_mediation,
                    args=[1, "Fix the bug"],
                )

                again = await wait_for_freeze(first, 2)

                data = await pool.fetchval(
                    "SELECT state_data FROM execution_states WHERE id=$1",
                    again["snapshot_id"],
                )

                state = json.loads(data)

                assert state["mediation_decision"] == "Fix the bug"

                assert again["snapshot_id"] != frozen["snapshot_id"]

                assert await scheduled_activities(first) == expected + [
                    "set_project_status",
                    "run_graph_activity",
                    "save_freeze",
                ]

                print("PASS: Valid signal resumed graph and saved the next checkpoint")

            finally:

                for handle in handles:

                    if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:

                        await handle.terminate("Test cleanup")

    finally:

        await pool.execute(
            "DELETE FROM execution_states WHERE project_id=$1",
            second_id,
        )

        await pool.execute(
            "DELETE FROM projects WHERE id=$1",
            second_id,
        )


@pytest.mark.asyncio
async def test_approved_workflow_completes(project):

    pool, project_id, _ = project

    client = await Client.connect(
        os.getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    )

    queue = f"freeze-test-{uuid4()}"
    activities = SnapshotActivities(pool)

    @activity.defn(name="run_graph_activity")
    async def approved_graph(prompt: str) -> dict:

        return {
            "status": "Completed",
            "is_approved": True,
        }

    async with Worker(
        client,
        task_queue=queue,
        workflows=[AgenticWorkflow],
        activities=[
            approved_graph,
            activities.save_freeze,
            activities.set_project_status,
        ],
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

            assert result["status"] == "Completed"

            assert await pool.fetchval(
                "SELECT status FROM projects WHERE id=$1",
                project_id,
            ) == "Completed"

            assert await pool.fetchval(
                "SELECT count(*) FROM execution_states WHERE project_id=$1",
                project_id,
            ) == 0

            print("PASS: Approved workflow completed without freezing")

        finally:

            if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:

                await handle.terminate("Test cleanup")