import os

from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

from app import snapshots


# ایجاد پروژه آزمایشی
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
            INSERT INTO projects (name, status)
            VALUES ('Project Status Test', 'Running')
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
                """
                DELETE FROM projects
                WHERE id = $1
                """,
                project_id,
            )


# تست اول: تغییر وضعیت پروژه
@pytest.mark.asyncio
async def test_project_waiting_for_human(project):

    pool, project_id, run_id = project

    await snapshots.save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        {"iteration_count": 3},
    )

    status = await pool.fetchval(
        """
        SELECT status
        FROM projects
        WHERE id = $1
        """,
        project_id,
    )

    assert status == "Waiting_for_Human"


# تست دوم: ثبت زمان توقف پروژه
@pytest.mark.asyncio
async def test_project_paused_at(project):

    pool, project_id, run_id = project

    await snapshots.save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        {"iteration_count": 3},
    )

    paused_at = await pool.fetchval(
        """
        SELECT paused_at
        FROM projects
        WHERE id = $1
        """,
        project_id,
    )

    assert paused_at is not None
    assert paused_at.tzinfo is not None


# تست سوم: جست‌وجوی وضعیت پروژه در JSONB
@pytest.mark.asyncio
async def test_jsonb_waiting_status(project):

    pool, project_id, run_id = project

    await snapshots.save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        {"iteration_count": 3},
    )

    result = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM execution_states
        WHERE project_id = $1
          AND workflow_run_id = $2
          AND state_data @>
              '{"status":"Waiting_for_Human"}'::jsonb
        """,
        project_id,
        run_id,
    )

    assert result == 1


# تست چهارم: ثابت ماندن زمان توقف هنگام Retry
@pytest.mark.asyncio
async def test_retry_preserves_paused_at(project):

    pool, project_id, run_id = project

    state = {"iteration_count": 3}

    await snapshots.save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        state,
    )

    first_time = await pool.fetchval(
        """
        SELECT paused_at
        FROM projects
        WHERE id = $1
        """,
        project_id,
    )

    # اجرای مجدد همان درخواست
    await snapshots.save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        state,
    )

    second_time = await pool.fetchval(
        """
        SELECT paused_at
        FROM projects
        WHERE id = $1
        """,
        project_id,
    )

    assert first_time is not None
    assert first_time == second_time


# تست پنجم: Rollback هم‌زمان هر دو جدول
@pytest.mark.asyncio
async def test_atomic_transaction_rollback(
    project,
    monkeypatch,
):

    pool, project_id, run_id = project

    original = snapshots.mark_project_waiting_for_human

    async def fail_after_update(conn, project_id):

        await original(conn, project_id)

        # ایجاد خطای عمدی بعد از تغییر وضعیت
        await conn.execute("SELECT 1/0")

    monkeypatch.setattr(
        snapshots,
        "mark_project_waiting_for_human",
        fail_after_update,
    )

    with pytest.raises(asyncpg.DivisionByZeroError):

        await snapshots.save_snapshot(
            pool,
            project_id,
            run_id,
            1,
            {"iteration_count": 3},
        )

    # بررسی بازگشت وضعیت پروژه
    row = await pool.fetchrow(
        """
        SELECT status, paused_at
        FROM projects
        WHERE id = $1
        """,
        project_id,
    )

    assert row["status"] == "Running"
    assert row["paused_at"] is None

    # بررسی حذف چک‌پوینت ثبت‌شده در تراکنش ناموفق
    count = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM execution_states
        WHERE project_id = $1
        """,
        project_id,
    )

    assert count == 0