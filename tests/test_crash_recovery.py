import asyncio
import json
import os
import subprocess
import sys

from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
)

from workflows import AgenticWorkflow

from tests.test_workflow_freezing import (
    wait_for_freeze,
    scheduled_activities,
)


ROOT = Path(__file__).resolve().parents[1]

COMPOSE_FILE = ROOT / "tests" / "compose.recovery.yml"

# ترتیب Activityهای مورد انتظار در هر چرخه فریز
EXPECTED_ACTIVITIES = [
    "run_graph_activity",
    "save_freeze",
    "summarize_freeze",
]

# اجرای دستورات Docker
def docker(*args, timeout=120):

    result = subprocess.run(
        ["docker", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )

    if result.returncode != 0:
        raise RuntimeError(
            result.stderr or result.stdout
        )

    return result.stdout.strip()


# دریافت اطلاعات کامل چک‌پوینت
async def get_snapshot(pool, snapshot_id):

    row = await pool.fetchrow(
        """
        SELECT
            s.id,
            s.project_id,
            s.workflow_run_id,
            s.freeze_seq,
            s.state_data,
            s.updated_at,
            p.status,
            p.paused_at
        FROM execution_states s
        JOIN projects p ON p.id = s.project_id
        WHERE s.id = $1
        """,
        snapshot_id,
    )

    assert row is not None
    assert row["status"] == "Waiting_for_Human"
    assert row["paused_at"] is not None

    state = json.loads(row["state_data"])

    assert state["status"] == "Waiting_for_Human"
    assert state["iteration_count"] == 3
    assert state["conflicts"]
    assert state["history"]

    return dict(row)


# انتظار برای آماده شدن Temporal
async def connect_temporal(address):

    for attempt in range(45):

        try:

            async with asyncio.timeout(4):

                client = await Client.connect(address)

                if await client.service_client.check_health():
                    return client

        except (RuntimeError, OSError, TimeoutError):

            if attempt == 44:
                raise

        await asyncio.sleep(1)

    raise RuntimeError("Temporal server is not ready")


# بررسی مصرف منابع Worker
def show_worker_stats(container_id):

    for _ in range(2):

        result = docker(
            "stats",
            "--no-stream",
            "--format",
            "CPU: {{.CPUPerc}} | RAM: {{.MemUsage}}",
            container_id,
            timeout=30,
        )

        print(result)


# تست اصلی Crash Recovery
@pytest.mark.asyncio
@pytest.mark.skipif(
    os.getenv("RUN_CRASH_RECOVERY") != "1",
    reason="Docker crash recovery test is disabled",
)
async def test_crash_recovery():

    stack = f"freezecheck-{uuid4().hex[:12]}"

    def compose(*args, timeout=120):

        return docker(
            "compose",
            "-p",
            stack,
            "-f",
            str(COMPOSE_FILE),
            *args,
            timeout=timeout,
        )

    print(f"\nTest environment: {stack}")

    try:

        # ساخت Worker آزمایشی
        compose("build", "worker", timeout=1200)

        # اجرای PostgreSQL و Temporal
        compose(
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            "120",
            "db",
            "temporal",
            timeout=300,
        )

        db_address = compose(
            "port",
            "db",
            "5432",
        )

        temporal_address = compose(
            "port",
            "temporal",
            "7233",
        )

        database_url = (
            "postgresql://postgres:local_test_only"
            f"@{db_address}/freeze_test"
        )

        client = await connect_temporal(
            temporal_address
        )

        print("PASS: Temporal server connected.")

        # اجرای Migration روی دیتابیس آزمایشی
        subprocess.run(
            [
                sys.executable,
                "-m",
                "alembic",
                "upgrade",
                "head",
            ],
            cwd=ROOT,
            env={
                **os.environ,
                "DATABASE_URL": database_url,
            },
            check=True,
            timeout=120,
        )

        print("PASS: Database migrations completed.")

        # اجرای Worker
        compose(
            "up",
            "-d",
            "--no-deps",
            "worker",
        )

        container_id = compose(
            "ps",
            "-q",
            "worker",
        )

        assert container_id

        print("PASS: Docker Worker started.")

        async with asyncpg.create_pool(
            database_url,
            min_size=1,
            max_size=3,
        ) as pool:

            assert await pool.fetchval(
                "SELECT current_database()"
            ) == "freeze_test"

            runs = []

            # ساخت دو پروژه آزمایشی
            for number in (1, 2):

                project_id = await pool.fetchval(
                    """
                    INSERT INTO projects(name, status)
                    VALUES ($1, 'Running')
                    RETURNING id
                    """,
                    f"Crash Recovery Project {number}",
                )

                handle = await client.start_workflow(
                    AgenticWorkflow.run,
                    args=[
                        project_id,
                        "Write a calculator",
                    ],
                    id=f"recovery-{uuid4().hex}",
                    task_queue="recovery-only",
                )

                frozen = await wait_for_freeze(
                    handle,
                    1,
                )

                assert frozen["frozen"] is True

                assert (
                    frozen["phase"]
                    == "Waiting_for_Human"
                )

                assert frozen["decision_received"] is False

                saved = await get_snapshot(
                    pool,
                    frozen["snapshot_id"],
                )

                assert saved["project_id"] == project_id
                assert saved["freeze_seq"] == 1

                assert (
                    saved["workflow_run_id"]
                    == handle.first_execution_run_id
                )

                runs.append(
                    (handle, frozen, saved)
                )

                print(
                    f"Workflow {number}: {handle.id}"
                )

                print(
                    f"Snapshot ID: {saved['id']}"
                )

            print("PASS: Both workflows frozen.")

            # بررسی مصرف منابع قبل از کرش
            print("\nWorker resources before crash:")

            show_worker_stats(container_id)

            for handle, _, _ in runs:

                assert (
                    await scheduled_activities(handle)
                    == EXPECTED_ACTIVITIES
                )

            print("PASS: No additional activities.")

            # کرش عمدی Worker
            compose(
                "kill",
                "-s",
                "SIGKILL",
                "worker",
            )

            exit_code = docker(
                "wait",
                container_id,
                timeout=30,
            )

            assert exit_code == "137"

            print("PASS: Worker killed with SIGKILL.")

            # بررسی اطلاعات هنگام خاموش بودن Worker
            for handle, _, saved in runs:

                current = await get_snapshot(
                    pool,
                    saved["id"],
                )

                assert current == saved

                description = await handle.describe()

                assert (
                    description.status
                    == WorkflowExecutionStatus.RUNNING
                )

            print("PASS: JSONB snapshots survived crash.")

            # راه‌اندازی مجدد Worker
            compose("start", "worker")

            print("PASS: Worker restarted.")

            # بررسی بازیابی Workflowها
            for handle, frozen, saved in runs:

                async with asyncio.timeout(90):

                    while True:

                        try:

                            recovered = await asyncio.wait_for(
                                handle.query(
                                    AgenticWorkflow.freeze_status
                                ),
                                timeout=25,
                            )

                            break

                        except TimeoutError:
                            continue

                assert recovered == frozen

                description = await handle.describe()

                assert (
                    description.run_id
                    == saved["workflow_run_id"]
                )

                assert (
                    description.status
                    == WorkflowExecutionStatus.RUNNING
                )

                current = await get_snapshot(
                    pool,
                    saved["id"],
                )

                assert current == saved

                assert (
                    await scheduled_activities(handle)
                    == EXPECTED_ACTIVITIES
                )

                print(
                    f"Recovered Run ID: {description.run_id}"
                )

                print(f"Recovered state: {recovered}")

            print("PASS: Both workflows recovered.")
            print("PASS: Original Run IDs preserved.")
            print("PASS: JSONB data unchanged.")
            print("PASS: No duplicate activities.")

            # بررسی مصرف منابع بعد از کرش
            print("\nWorker resources after recovery:")

            show_worker_stats(container_id)

            # توقف اختیاری برای گرفتن اسکرین‌شات
            if os.getenv("SHOW_RECOVERY_UI") == "1":

                ui_address = compose(
                    "port",
                    "temporal",
                    "8233",
                )

                print(
                    f"\nTemporal UI: http://{ui_address}"
                )

                await asyncio.to_thread(
                    input,
                    "Take screenshot, then press Enter: ",
                )

            # ارسال تصمیم انسان به پروژه اول
            first, _, old_snapshot = runs[0]

            decision = "Fix the reported bugs."

            await first.signal(
                AgenticWorkflow.submit_mediation,
                args=[1, decision],
            )

            resumed = await wait_for_freeze(
                first,
                2,
            )

            new_snapshot = await get_snapshot(
                pool,
                resumed["snapshot_id"],
            )

            assert (
                new_snapshot["id"]
                != old_snapshot["id"]
            )

            assert new_snapshot["freeze_seq"] == 2

            assert (
                new_snapshot["project_id"]
                == old_snapshot["project_id"]
            )

            assert (
                new_snapshot["workflow_run_id"]
                == old_snapshot["workflow_run_id"]
            )

            new_state = json.loads(
                new_snapshot["state_data"]
            )

            assert (
                new_state["mediation_decision"]
                == decision
            )

                        # بررسی ترتیب Activityها بعد از Resume و فریز مجدد
            assert await scheduled_activities(first) == [
                *EXPECTED_ACTIVITIES,
                "set_project_status",
                *EXPECTED_ACTIVITIES,
            ]

            print("PASS: Human signal received.")
            print("PASS: Workflow resumed successfully.")
            print("PASS: New checkpoint created.")

            # اطمینان از فریز ماندن پروژه دوم
            second, frozen, _ = runs[1]

            assert await second.query(
                AgenticWorkflow.freeze_status
            ) == frozen

            assert (
                await scheduled_activities(second)
                == EXPECTED_ACTIVITIES
            )

            count = await pool.fetchval(
                "SELECT COUNT(*) FROM execution_states"
            )

            assert count == 3

            print("PASS: Second workflow remained frozen.")
            print("PASS: Crash recovery test completed.")

    except Exception:

        try:
            print(
                compose(
                    "logs",
                    "--tail",
                    "50",
                    "worker",
                )
            )
        except (RuntimeError, subprocess.TimeoutExpired):
            pass

        raise

    finally:

        # حذف محیط مستقل آزمایشی
        compose(
            "down",
            "--volumes",
            "--rmi",
            "local",
            timeout=180,
        )

        print("Test environment cleaned up.")