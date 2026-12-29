import json

from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from httpx import ASGITransport, AsyncClient

from app.main import app

from app.core.conflict_summarizer import (
    fallback_summary,
)

from activities import SnapshotActivities

from tests.test_project_status import project  # noqa: F401
from tests.test_mediation_api import freeze


# آماده‌سازی API و دیتابیس آزمایشی
@pytest_asyncio.fixture
async def summary_api(project, monkeypatch):

    pool, project_id, run_id = project

    monkeypatch.setattr(
        app.state,
        "mediation_pool",
        pool,
        raising=False,
    )

    url = f"/api/v1/projects/{project_id}/conflict-summary"

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:

        yield client, pool, project_id, run_id, url


# ذخیره خلاصه آزمایشی در PostgreSQL
async def save_test_summary(pool, snapshot_id, summary):

    await pool.execute(
        """
        UPDATE execution_states
        SET state_data = jsonb_set(
            state_data,
            '{conflict_summary}',
            $2::jsonb
        )
        WHERE id = $1
        """,
        snapshot_id,
        summary.model_dump_json(),
    )


# تست 1: پروژه ناموجود
@pytest.mark.asyncio
async def test_unknown_project(summary_api):

    client, _, _, _, _ = summary_api

    response = await client.get(
        "/api/v1/projects/-1/conflict-summary"
    )

    assert response.status_code == 404

    print("\nPASS: Unknown project rejected - HTTP 404")


# تست 2: پروژه در حال اجرا
@pytest.mark.asyncio
async def test_running_project(summary_api):

    client, _, _, _, url = summary_api

    response = await client.get(url)

    assert response.status_code == 404

    print("\nPASS: Running project rejected - HTTP 404")


# تست 3: پروژه تکمیل‌شده
@pytest.mark.asyncio
async def test_completed_project(summary_api):

    client, pool, project_id, _, url = summary_api

    await pool.execute(
        """
        UPDATE projects
        SET status = 'Completed'
        WHERE id = $1
        """,
        project_id,
    )

    response = await client.get(url)

    assert response.status_code == 404

    print("\nPASS: Completed project rejected - HTTP 404")


# تست 4: دریافت خلاصه معتبر
@pytest.mark.asyncio
async def test_get_conflict_summary(
    summary_api,
    mock_conflict_summarizer,
):

    client, pool, project_id, run_id, url = summary_api

    mock_service, summaries = mock_conflict_summarizer

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
    )

    await save_test_summary(
        pool,
        snapshot_id,
        summaries[0],
    )

    response = await client.get(url)

    assert response.status_code == 200

    data = response.json()

    assert data["project_id"] == project_id
    assert data["execution_state_id"] == snapshot_id

    assert data["source_node"] == "1"
    assert data["target_node"] == "3"

    assert data["paused_at"] is not None
    assert data["summary_status"] == "ready"

    assert (
        data["conflict_summary"]
        == summaries[0].model_dump()
    )

    assert data["logs"] == []

    assert response.headers["cache-control"] == "no-store"

    mock_service.assert_not_awaited()

    print("\nPASS: Conflict summary retrieved")
    print("HTTP Status:", response.status_code)

    print(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
        )
    )


# تست 5: دریافت آخرین چک‌پوینت
@pytest.mark.asyncio
async def test_latest_conflict_summary(
    summary_api,
    mock_conflict_summarizer,
):

    client, pool, project_id, run_id, url = summary_api

    _, summaries = mock_conflict_summarizer

    # فریز اول
    first_id = await freeze(
        pool,
        project_id,
        run_id,
        seq=1,
    )

    await save_test_summary(
        pool,
        first_id,
        summaries[0],
    )

    # فریز دوم
    second_id = await freeze(
        pool,
        project_id,
        run_id,
        seq=2,
    )

    # جلوگیری از نمایش خلاصه قبلی
    pending = await client.get(url)

    assert pending.status_code == 202

    assert (
        pending.json()["execution_state_id"]
        == second_id
    )

    assert pending.json()["conflict_summary"] is None

    await save_test_summary(
        pool,
        second_id,
        summaries[1],
    )

    response = await client.get(url)

    assert response.status_code == 200

    data = response.json()

    assert data["execution_state_id"] == second_id
    assert data["execution_state_id"] != first_id

    assert (
        data["conflict_summary"]
        == summaries[1].model_dump()
    )

    print("\nPASS: Latest snapshot selected")
    print("PASS: Previous summary not reused")
    print("First snapshot:", first_id)
    print("Second snapshot:", second_id)
    print("Returned snapshot:", data["execution_state_id"])


# تست 6: بررسی Cache هنگام رفرش صفحه
@pytest.mark.asyncio
async def test_summary_refresh_cache(
    summary_api,
    mock_conflict_summarizer,
    monkeypatch,
):

    client, pool, project_id, run_id, url = summary_api

    mock_service, summaries = mock_conflict_summarizer

    mock_post = AsyncMock()

    monkeypatch.setattr(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        mock_post,
    )

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
    )

    await save_test_summary(
        pool,
        snapshot_id,
        summaries[0],
    )

    # شبیه‌سازی پنج بار رفرش صفحه
    for _ in range(5):

        response = await client.get(url)

        assert response.status_code == 200

        assert (
            response.json()["conflict_summary"]
            == summaries[0].model_dump()
        )

    mock_service.assert_not_awaited()
    mock_post.assert_not_awaited()

    print("\nPASS: Cached summary reused")
    print("GET requests: 5")
    print("LLM requests:", mock_post.await_count)
    print("PASS: No duplicate token consumption")


# تست 7: دریافت لاگ‌های اختیاری
@pytest.mark.asyncio
async def test_optional_logs(
    summary_api,
    mock_conflict_summarizer,
):

    client, pool, project_id, run_id, url = summary_api

    _, summaries = mock_conflict_summarizer

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
    )

    await save_test_summary(
        pool,
        snapshot_id,
        summaries[0],
    )

    response = await client.get(
        url,
        params={"include_logs": True},
    )

    assert response.status_code == 200

    data = response.json()

    assert len(data["logs"]) == 2

    assert "3" in data["logs"][0]

    assert "messages" not in data
    assert "state_data" not in data
    assert "conflicts" not in data
    assert "history" not in data

    print("\nPASS: Optional logs returned")
    print("PASS: Raw GraphState excluded")

    print(
        json.dumps(
            data["logs"],
            ensure_ascii=False,
            indent=2,
        )
    )


# تست 8: آماده نبودن خلاصه هنگام فریز
@pytest.mark.asyncio
async def test_pending_summary(summary_api):

    client, pool, project_id, run_id, url = summary_api

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
    )

    response = await client.get(url)

    assert response.status_code == 202

    data = response.json()

    assert data["execution_state_id"] == snapshot_id

    assert data["summary_status"] == "pending"

    assert data["conflict_summary"] is None

    assert response.headers["retry-after"] == "2"

    print("\nPASS: Pending summary handled")
    print("HTTP Status:", response.status_code)
    print("Retry-After:", response.headers["retry-after"])


# تست 9: تغییر وضعیت Pending به Ready
@pytest.mark.asyncio
async def test_pending_to_ready(
    summary_api,
    mock_conflict_summarizer,
):

    client, pool, project_id, run_id, url = summary_api

    _, summaries = mock_conflict_summarizer

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
    )

    first_response = await client.get(url)

    assert first_response.status_code == 202

    await save_test_summary(
        pool,
        snapshot_id,
        summaries[0],
    )

    second_response = await client.get(url)

    assert second_response.status_code == 200

    assert (
        second_response.json()["summary_status"]
        == "ready"
    )

    assert (
        second_response.json()["conflict_summary"]
        == summaries[0].model_dump()
    )

    print("\nPASS: Pending changed to ready")
    print("First response: 202")
    print("Second response: 200")


# تست 10: عدم نمایش تعارض قبلی بعد از Resume
@pytest.mark.asyncio
async def test_no_conflict_after_resume(
    summary_api,
    mock_conflict_summarizer,
):

    client, pool, project_id, run_id, url = summary_api

    _, summaries = mock_conflict_summarizer

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
    )

    await save_test_summary(
        pool,
        snapshot_id,
        summaries[0],
    )

    before = await client.get(url)

    assert before.status_code == 200

    activities = SnapshotActivities(pool)

    await activities.set_project_status(
        project_id,
        "Running",
        snapshot_id,
    )

    after = await client.get(url)

    assert after.status_code == 404

    print("\nPASS: Old conflict hidden after resume")
    print("Before resume: 200")
    print("After resume: 404")


# تست 11: مدیریت خلاصه نامعتبر ذخیره‌شده
@pytest.mark.asyncio
async def test_invalid_cached_summary(summary_api):

    client, pool, project_id, run_id, url = summary_api

    snapshot_id = await freeze(
        pool,
        project_id,
        run_id,
    )

    await pool.execute(
        """
        UPDATE execution_states
        SET state_data = jsonb_set(
            state_data,
            '{conflict_summary}',
            '{"invalid": true}'::jsonb
        )
        WHERE id = $1
        """,
        snapshot_id,
    )

    response = await client.get(url)

    assert response.status_code == 200

    data = response.json()

    assert (
        data["conflict_summary"]
        == fallback_summary().model_dump()
    )

    print("\nPASS: Invalid cached summary handled")
    print("PASS: Fallback returned successfully")