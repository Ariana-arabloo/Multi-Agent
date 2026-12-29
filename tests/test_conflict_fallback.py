import json

from unittest.mock import AsyncMock

import httpx
import pytest

from httpx import ASGITransport, AsyncClient

from activities import (
    SnapshotActivities,
    run_graph_activity,
)

from app.main import app

from app.core.conflict_summarizer import (
    fallback_summary,
    summarize_conflict,
)

from schemas import ConflictSummarySchema

from tests.test_project_status import project  # noqa: F401


# تنظیمات آزمایشی مدل
@pytest.fixture(autouse=True)
def summary_settings(monkeypatch):

    monkeypatch.setenv(
        "CONFLICT_SUMMARY_MODEL",
        "mock-summary-model",
    )

    monkeypatch.setenv(
        "LITELLM_PROXY_URL",
        "http://localhost:4000",
    )

    monkeypatch.delenv(
        "LITELLM_PROXY_KEY",
        raising=False,
    )


# ساخت State آزمایشی
@pytest.fixture
def conflict_state():

    return {
        "messages": [
            {
                "type": "ai",
                "data": {
                    "name": "developer",
                    "content": "The application is ready.",
                },
            },
            {
                "type": "ai",
                "data": {
                    "name": "tester",
                    "content": "A critical bug was found.",
                },
            },
        ],
        "status": "human_mediation",
        "iteration_count": 3,
        "source_node": "1",
        "target_node": "3",
    }


# ساخت خلاصه معتبر آزمایشی
@pytest.fixture
def valid_summary():

    return {
        "one_line_summary": "اختلاف درباره انتشار نسخه جدید",
        "conflict_topic": "انتشار نرم‌افزار",
        "agent_a_name": "developer",
        "agent_a_position": "نسخه آماده انتشار است.",
        "agent_b_name": "tester",
        "agent_b_position": "یک ایراد جدی باید برطرف شود.",
    }


# شبیه‌سازی درخواست HTTP مدل
@pytest.fixture
def mock_llm(monkeypatch):

    mock_post = AsyncMock()

    monkeypatch.setattr(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        mock_post,
    )

    return mock_post


# ساخت پاسخ شبیه‌سازی‌شده LiteLLM
def create_response(
    content=None,
    status_code=200,
):

    return httpx.Response(
        status_code=status_code,
        request=httpx.Request(
            "POST",
            "http://localhost:4000/chat/completions",
        ),
        json={
            "choices": [
                {
                    "message": {
                        "content": content,
                    }
                }
            ]
        },
    )


# بررسی استاندارد بودن خروجی Fallback
def assert_valid_fallback(result):

    assert isinstance(
        result,
        ConflictSummarySchema,
    )

    assert result == fallback_summary()

    assert len(result.model_dump()) == 6

    assert result.agent_a_name == "developer"

    assert result.agent_b_name == "tester"

    assert "پنل داوری" in result.one_line_summary

    assert "Traceback" not in result.model_dump_json()

    assert "Exception" not in result.model_dump_json()


# تست 1: خروجی معتبر مدل
@pytest.mark.asyncio
async def test_successful_summary(
    conflict_state,
    valid_summary,
    mock_llm,
):

    mock_llm.return_value = create_response(
        json.dumps(
            valid_summary,
            ensure_ascii=False,
        )
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert result.model_dump() == valid_summary

    assert result != fallback_summary()

    payload = mock_llm.call_args.kwargs["json"]

    assert payload["temperature"] == 0

    print("\nPASS: Valid summary generated")
    print("PASS: Temperature is zero")
    print(result.model_dump_json(indent=2))


# تست 2: نبود فیلد اجباری
@pytest.mark.asyncio
async def test_invalid_schema(
    conflict_state,
    valid_summary,
    mock_llm,
):

    del valid_summary["agent_b_position"]

    mock_llm.return_value = create_response(
        json.dumps(valid_summary)
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print("\nPASS: Invalid schema rejected")
    print("PASS: Standard fallback returned")


# تست 3: JSON خراب
@pytest.mark.asyncio
async def test_malformed_json(
    conflict_state,
    mock_llm,
):

    mock_llm.return_value = create_response(
        '{"conflict_topic":'
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print("\nPASS: Malformed JSON handled")


# تست 4: پاسخ خالی
@pytest.mark.asyncio
async def test_empty_response(
    conflict_state,
    mock_llm,
):

    mock_llm.return_value = create_response("")

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print("\nPASS: Empty model response handled")


# تست 5: ساختار ناقص پاسخ LiteLLM
@pytest.mark.asyncio
async def test_incomplete_response(
    conflict_state,
    mock_llm,
):

    mock_llm.return_value = httpx.Response(
        status_code=200,
        request=httpx.Request(
            "POST",
            "http://localhost:4000/chat/completions",
        ),
        json={
            "choices": [],
        },
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print("\nPASS: Incomplete response handled")


# تست 6: نام اشتباه عامل
@pytest.mark.asyncio
async def test_wrong_agent_names(
    conflict_state,
    valid_summary,
    mock_llm,
):

    valid_summary["agent_a_name"] = "unknown_agent"

    mock_llm.return_value = create_response(
        json.dumps(valid_summary)
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print("\nPASS: Invalid agent names rejected")


# تست 7: Timeout مدل
@pytest.mark.asyncio
async def test_model_timeout(
    conflict_state,
    mock_llm,
):

    mock_llm.side_effect = httpx.ReadTimeout(
        "LiteLLM timeout"
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print("\nPASS: Timeout handled successfully")
    print(result.model_dump_json(indent=2))


# تست 8: قطع ارتباط با مدل
@pytest.mark.asyncio
async def test_model_connection_error(
    conflict_state,
    mock_llm,
):

    mock_llm.side_effect = httpx.ConnectError(
        "Connection refused"
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print("\nPASS: Connection error handled")


# تست‌های 9 تا 11: خطاهای HTTP
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status_code",
    [429, 500, 503],
)
async def test_http_errors(
    conflict_state,
    mock_llm,
    status_code,
):

    mock_llm.return_value = create_response(
        status_code=status_code
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    print(
        f"\nPASS: HTTP {status_code} handled"
    )

    print("PASS: Fallback returned successfully")


# تست 12: خطای غیرمنتظره سرویس
@pytest.mark.asyncio
async def test_unexpected_error(
    conflict_state,
    mock_llm,
):

    mock_llm.side_effect = RuntimeError(
        "Unexpected internal service error"
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_awaited_once()

    assert_valid_fallback(result)

    assert (
        "Unexpected internal service error"
        not in result.model_dump_json()
    )

    print("\nPASS: Unexpected error handled")
    print("PASS: Internal error details hidden")


# تست 13: تنظیم نبودن مدل
@pytest.mark.asyncio
async def test_missing_model(
    conflict_state,
    mock_llm,
    monkeypatch,
):

    monkeypatch.delenv(
        "CONFLICT_SUMMARY_MODEL",
        raising=False,
    )

    result = await summarize_conflict(
        conflict_state
    )

    mock_llm.assert_not_awaited()

    assert_valid_fallback(result)

    print("\nPASS: Missing model configuration handled")
    print("LLM requests: 0")


# تست 14: ذخیره Fallback و حفظ وضعیت فریز
@pytest.mark.asyncio
async def test_fallback_saved_in_database(
    project,
    mock_llm,
):

    pool, project_id, run_id = project

    activities = SnapshotActivities(pool)

    # اجرای گراف تا رسیدن به بن‌بست
    state = await run_graph_activity(
        "Write a calculator"
    )

    assert state["status"] == "human_mediation"

    # ذخیره Snapshot
    snapshot_id = await activities.save_freeze(
        project_id,
        run_id,
        1,
        state,
    )

    # دریافت اطلاعات قبل از خلاصه‌سازی
    before = json.loads(
        await pool.fetchval(
            """
            SELECT state_data
            FROM execution_states
            WHERE id = $1
            """,
            snapshot_id,
        )
    )

    # شبیه‌سازی خطای سرویس
    mock_llm.return_value = create_response(
        status_code=503
    )

    # اجرای Activity
    await activities.summarize_freeze(
        snapshot_id
    )

    # اجرای مجدد برای بررسی Cache
    await activities.summarize_freeze(
        snapshot_id
    )

    mock_llm.assert_awaited_once()

    # دریافت وضعیت نهایی
    row = await pool.fetchrow(
        """
        SELECT
            s.state_data,
            p.status,
            p.paused_at
        FROM execution_states s
        JOIN projects p
            ON p.id = s.project_id
        WHERE s.id = $1
        """,
        snapshot_id,
    )

    saved_state = json.loads(
        row["state_data"]
    )

    # بررسی حفظ وضعیت فریز
    assert row["status"] == "Waiting_for_Human"

    assert row["paused_at"] is not None

    # بررسی حفظ اطلاعات قبلی
    assert saved_state == {
        **before,
        "conflict_summary": fallback_summary().model_dump(),
    }

    print("\nPASS: Fallback saved in PostgreSQL")
    print("PASS: Original snapshot preserved")
    print("PASS: Freeze status preserved")
    print("PASS: Fallback cache reused")

    print("Snapshot ID:", snapshot_id)
    print("LLM requests:", mock_llm.await_count)

    print(
        json.dumps(
            saved_state["conflict_summary"],
            ensure_ascii=False,
            indent=2,
        )
    )


# تست 15: دریافت Fallback از Endpoint
@pytest.mark.asyncio
async def test_fallback_api_response(
    project,
    mock_llm,
    monkeypatch,
):

    pool, project_id, run_id = project

    activities = SnapshotActivities(pool)

    monkeypatch.setattr(
        app.state,
        "mediation_pool",
        pool,
        raising=False,
    )

    # اجرای گراف
    state = await run_graph_activity(
        "Write a calculator"
    )

    # ذخیره فریز
    snapshot_id = await activities.save_freeze(
        project_id,
        run_id,
        1,
        state,
    )

    # شبیه‌سازی Timeout
    mock_llm.side_effect = httpx.ReadTimeout(
        "LiteLLM timeout"
    )

    await activities.summarize_freeze(
        snapshot_id
    )

    mock_llm.assert_awaited_once()

    url = (
        f"/api/v1/projects/{project_id}/conflict-summary"
    )

    # دریافت Fallback از API
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:

        # شبیه‌سازی سه بار باز کردن پنل
        for _ in range(3):

            response = await client.get(url)

            assert response.status_code == 200

            data = response.json()

            assert data["execution_state_id"] == snapshot_id

            assert data["summary_status"] == "ready"

            assert (
                data["conflict_summary"]
                == fallback_summary().model_dump()
            )

    # بررسی عدم درخواست مجدد مدل
    mock_llm.assert_awaited_once()

    print("\nPASS: Fallback returned through API")
    print("PASS: Mediation panel remains accessible")
    print("PASS: No repeated LLM request")

    print("HTTP Status:", response.status_code)
    print("GET requests: 3")
    print("Total LLM requests:", mock_llm.await_count)