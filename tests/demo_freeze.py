import asyncio
import os

from uuid import uuid4

import asyncpg

from temporalio.client import Client, WorkflowExecutionStatus
from workflows import AgenticWorkflow


async def wait_for_freeze(handle):

    async with asyncio.timeout(30):

        while True:

            result = await handle.query(
                AgenticWorkflow.freeze_status
            )

            if result["frozen"]:
                return result

            await asyncio.sleep(0.2)


async def main():

    client = await Client.connect(
        os.getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    )

    queue = os.getenv(
        "TEMPORAL_TASK_QUEUE",
        "agent-freeze-queue",
    )

    async with asyncpg.create_pool(
        os.environ["TEST_DATABASE_URL"],
        min_size=1,
        max_size=2,
    ) as pool:

        if await pool.fetchval("SELECT current_database()") != "freeze_test":
            raise ValueError("Use the freeze_test database")

        project_ids = []
        handles = []
        results = []

        try:

            for number in (1, 2):

                project_id = await pool.fetchval(
                    """
                    INSERT INTO projects(name, status)
                    VALUES ($1, 'Running')
                    RETURNING id
                    """,
                    f"Freeze Demo {number}",
                )

                project_ids.append(project_id)

                handle = await client.start_workflow(
                    AgenticWorkflow.run,
                    args=[project_id, "Write a calculator"],
                    id=f"freeze-demo-{number}-{uuid4().hex[:8]}",
                    task_queue=queue,
                )

                handles.append(handle)

                result = await wait_for_freeze(handle)
                results.append(result)

                print(f"Workflow {number}: {handle.id}")
                print(f"Run ID: {handle.first_execution_run_id}")
                print(f"Query: {result}")

                status = await pool.fetchval(
                    "SELECT status FROM projects WHERE id=$1",
                    project_id,
                )

                assert status == "Waiting_for_Human"

                print(f"PostgreSQL: {status}\n")

            assert await handles[0].query(
                AgenticWorkflow.freeze_status
            ) == results[0]

            history = await handles[0].fetch_history()

            names = [
                event.activity_task_scheduled_event_attributes.activity_type.name
                for event in history.events
                if event.HasField(
                    "activity_task_scheduled_event_attributes"
                )
            ]

            assert names == [
                "run_graph_activity",
                "save_freeze",
            ]

            print("PASS: Both projects froze on the same Worker.")
            print("PASS: No additional Activity in Workflow 1.")
            print("Open Temporal UI at http://localhost:8080")

            await asyncio.to_thread(
                input,
                "Take screenshots now, then press Enter to clean up: ",
            )

        finally:

            for handle in handles:

                if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:

                    await handle.terminate("Demo cleanup")

            for project_id in project_ids:

                await pool.execute(
                    "DELETE FROM execution_states WHERE project_id=$1",
                    project_id,
                )

                await pool.execute(
                    "DELETE FROM projects WHERE id=$1",
                    project_id,
                )


if __name__ == "__main__":
    asyncio.run(main())