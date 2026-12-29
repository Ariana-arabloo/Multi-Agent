import asyncio
import os

from pathlib import Path

import asyncpg

from dotenv import load_dotenv

from temporalio.client import Client
from temporalio.worker import Worker


# بارگذاری تنظیمات محیطی پروژه
BASE_DIR = Path(__file__).resolve().parent

load_dotenv(BASE_DIR / ".env")


from activities import (
    call_litellm_activity,
    run_graph_activity,
    SnapshotActivities,
)

from workflows import AgenticWorkflow


# اجرای Worker
async def main():

    # دریافت تنظیمات Temporal
    temporal_address = os.getenv(
        "TEMPORAL_ADDRESS",
        "127.0.0.1:7233",
    )

    # دریافت صف اختصاصی Worker
    task_queue = os.getenv(
        "TEMPORAL_TASK_QUEUE",
        "agent-freeze-queue",
    )

    # دریافت آدرس دیتابیس
    database_url = os.getenv("DATABASE_URL")

    if not database_url:

        raise RuntimeError(
            "DATABASE_URL is not configured"
        )

    if not task_queue.strip():

        raise RuntimeError(
            "TEMPORAL_TASK_QUEUE is empty"
        )

    print("\n--- WORKER STARTUP ---", flush=True)

    print(
        f"Temporal Address: {temporal_address}",
        flush=True,
    )

    print(
        f"Task Queue: {task_queue}",
        flush=True,
    )

    # اتصال به Temporal
    client = await asyncio.wait_for(
        Client.connect(temporal_address),
        timeout=15,
    )

    print(
        "Temporal connected successfully",
        flush=True,
    )

    # ایجاد Connection Pool دیتابیس
    async with asyncpg.create_pool(
        database_url,
        min_size=1,
        max_size=5,
    ) as pool:

        # بررسی دیتابیس متصل به Worker
        database_name = await pool.fetchval(
            "SELECT current_database()"
        )

        print(
            f"Database: {database_name}",
            flush=True,
        )

        # بررسی وجود جدول‌های موردنیاز
        tables_ready = await pool.fetchval(
            """
            SELECT
                to_regclass('public.projects') IS NOT NULL
                AND
                to_regclass('public.execution_states') IS NOT NULL
            """
        )

        if not tables_ready:

            raise RuntimeError(
                "Required database tables are missing. "
                "Run Alembic migrations."
            )

        print(
            "Database connected successfully",
            flush=True,
        )

        # آماده‌سازی Activityهای مربوط به Snapshot
        activities = SnapshotActivities(pool)

        # ثبت Workflow و Activityها
        worker = Worker(
            client,
            task_queue=task_queue,

            workflows=[
                AgenticWorkflow,
            ],

            activities=[
                call_litellm_activity,
                run_graph_activity,
                activities.save_freeze,
                activities.summarize_freeze,
                activities.set_project_status,
            ],

            max_concurrent_activities=5,
        )

        print(
            f"Worker ready on task queue: {task_queue}",
            flush=True,
        )

        print(
            "Waiting for workflows...\n",
            flush=True,
        )

        # اجرای Worker
        await worker.run()


if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print(
            "\nWorker stopped successfully",
            flush=True,
        )