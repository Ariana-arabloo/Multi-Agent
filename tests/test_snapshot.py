import asyncio
import json
import os

from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

from langchain_core.messages import (
    AIMessage,
    HumanMessage,
    messages_from_dict,
)

from app import snapshots


# ساخت پروژه آزمایشی و اتصال به دیتابیس
@pytest_asyncio.fixture
async def project():

    url = os.getenv("TEST_DATABASE_URL")

    if not url:
        pytest.fail("TEST_DATABASE_URL is missing")

    async with asyncpg.create_pool(
        url,
        min_size=1,
        max_size=3,
    ) as pool:

        database = await pool.fetchval(
            "SELECT current_database()"
        )

        assert database == "freeze_test"

        project_id = await pool.fetchval(
            """
            INSERT INTO projects (name)
            VALUES ('Snapshot Test Project')
            RETURNING id
            """
        )

        try:
            yield pool, project_id, str(uuid4())

        finally:

            # پاک کردن اطلاعات آزمایشی
            await pool.execute(
                """
                DELETE FROM execution_states
                WHERE project_id = $1
                """,
                project_id,
            )

            await pool.execute(
                "DELETE FROM projects WHERE id = $1",
                project_id,
            )


# تست اول: ذخیره و بازیابی کامل GraphState
@pytest.mark.asyncio
async def test_save_snapshot_jsonb(project):

    pool, project_id, run_id = project

    state = {
        "iteration_count": 3,
        "is_approved": False,
        "messages": [
            HumanMessage(content="Write a calculator"),
            AIMessage(content="Critical bug found"),
        ],
        "variables": {
            "current_agent": "tester"
        },
        "conflicts": [
            "Code rejected by tester"
        ],
        "history": [
            "developer",
            "tester"
        ],
    }

    snapshot_id = await snapshots.save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        state,
    )

    assert snapshot_id is not None

    data = await pool.fetchval(
        """
        SELECT state_data
        FROM execution_states
        WHERE project_id = $1
          AND workflow_run_id = $2
          AND state_data @> '{"iteration_count": 3}'::jsonb
          AND updated_at IS NOT NULL
        """,
        project_id,
        run_id,
    )

    assert data is not None

    restored = json.loads(data)

    restored["messages"] = messages_from_dict(
        restored["messages"]
    )

    assert restored == {
        **state,
        "status": "Waiting_for_Human",
    }


# تست دوم: جلوگیری از ثبت چک‌پوینت تکراری
@pytest.mark.asyncio
async def test_prevent_duplicate_snapshot(project):

    pool, project_id, run_id = project

    state = {
        "iteration_count": 3,
        "is_approved": False,
    }

    ids = await asyncio.gather(
        *(
            snapshots.save_snapshot(
                pool,
                project_id,
                run_id,
                1,
                state,
            )
            for _ in range(3)
        )
    )

    assert len(set(ids)) == 1

    count = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM execution_states
        WHERE project_id = $1
        """,
        project_id,
    )

    assert count == 1


# تست سوم: Rollback هنگام خطای دیتابیس
@pytest.mark.asyncio
async def test_snapshot_rollback(
    project,
    monkeypatch,
):

    pool, project_id, run_id = project

    original = snapshots.insert_snapshot

    async def fail_after_insert(conn, *args):

        await original(conn, *args)

        # ایجاد خطای عمدی بعد از ثبت اطلاعات
        await conn.execute("SELECT 1/0")

    monkeypatch.setattr(
        snapshots,
        "insert_snapshot",
        fail_after_insert,
    )

    with pytest.raises(asyncpg.DivisionByZeroError):

        await snapshots.save_snapshot(
            pool,
            project_id,
            run_id,
            1,
            {"iteration_count": 3},
        )

    count = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM execution_states
        WHERE project_id = $1
        """,
        project_id,
    )

    assert count == 0


# تست چهارم: قطع اتصال قبل از Commit
@pytest.mark.asyncio
async def test_database_disconnect(
    project,
    monkeypatch,
):

    pool, project_id, run_id = project

    original = snapshots.insert_snapshot

    async def disconnect(conn, *args):

        await original(conn, *args)

        # قطع عمدی اتصال دیتابیس
        conn.terminate()

        raise ConnectionError(
            "Connection lost before commit"
        )

    monkeypatch.setattr(
        snapshots,
        "insert_snapshot",
        disconnect,
    )

    with pytest.raises(
        (ConnectionError, asyncpg.InterfaceError)
    ):

        await snapshots.save_snapshot(
            pool,
            project_id,
            run_id,
            1,
            {"iteration_count": 3},
        )

    count = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM execution_states
        WHERE project_id = $1
        """,
        project_id,
    )

    assert count == 0