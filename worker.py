import asyncio
import os

import asyncpg

from temporalio.client import Client
from temporalio.worker import Worker

from activities import (
    call_litellm_activity,
    run_graph_activity,
    SnapshotActivities,
)

from workflows import AgenticWorkflow


async def main():

    temporal_address = os.getenv(
        "TEMPORAL_ADDRESS",
        "127.0.0.1:7233",
    )

    task_queue = os.getenv(
        "TEMPORAL_TASK_QUEUE",
        "agent-freeze-queue",
    )

    database_url = os.environ["DATABASE_URL"]

    client = await Client.connect(temporal_address)

    async with asyncpg.create_pool(
        database_url,
        min_size=1,
        max_size=5,
    ) as pool:

        activities = SnapshotActivities(pool)

        worker = Worker(
            client,
            task_queue=task_queue,
            workflows=[AgenticWorkflow],
            activities=[
                call_litellm_activity,
                run_graph_activity,
                activities.save_freeze,
                activities.set_project_status,
            ],
            max_concurrent_activities=5,
        )

        print(
            f"Worker ready on task queue: {task_queue}",
            flush=True,
        )

        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())