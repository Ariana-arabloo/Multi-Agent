import json

from unittest.mock import AsyncMock, patch

import httpx
import pytest

from activities import (
    run_graph_activity,
    SnapshotActivities,
)

from tests.test_project_status import project  # noqa: F401
from app.core.conflict_summarizer import (
    CONFLICT_SUMMARY_SYSTEM_PROMPT,
    extract_conflict_messages,
    fallback_summary,
    summarize_conflict,
)

from schemas import ConflictSummarySchema
# تنظیم مدل آزمایشی بدون تغییر فایل .env
@pytest.fixture(autouse=True)
def mock_summary_settings(monkeypatch):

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
    # ساخت پیام‌های آزمایشی مشابه Snapshot واقعی
@pytest.fixture
def conflict_state():

    return {
        "messages": [
            {
                "type": "human",
                "data": {
                    "content": "Build an application"
                },
            },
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
        "iteration_count": 3,
        "status": "human_mediation",
        "source_node": "1",
        "target_node": "3",
        "stop_reason": "logical_deadlock_max_iterations",
    }
    # نمونه خروجی معتبر مدل زبانی
@pytest.fixture
def valid_summary():

    return {
        "one_line_summary": "اختلاف درباره آماده بودن نسخه برای انتشار",
        "conflict_topic": "انتشار نسخه جدید",
        "agent_a_name": "developer",
        "agent_a_position": "توسعه‌دهنده نسخه را آماده انتشار می‌داند.",
        "agent_b_name": "tester",
        "agent_b_position": "تستر وجود یک ایراد جدی را گزارش کرده است.",
    }
    # شبیه‌سازی پاسخ HTTP درگاه LiteLLM
def create_mock_response(data):

    return httpx.Response(
        status_code=200,
        request=httpx.Request(
            "POST",
            "http://localhost:4000/chat/completions",
        ),
        json={
            "choices": [
                {
                    "message": {
                        "content": json.dumps(
                            data,
                            ensure_ascii=False,
                        )
                    }
                }
            ]
        },
    )
    # تست 1: دریافت خلاصه معتبر از مدل
@pytest.mark.asyncio
async def test_valid_summary(
    conflict_state,
    valid_summary,
):

    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        mock_post.return_value = create_mock_response(
            valid_summary
        )

        result = await summarize_conflict(
            conflict_state
        )

        assert isinstance(
            result,
            ConflictSummarySchema,
        )

        assert result.model_dump() == valid_summary

        mock_post.assert_awaited_once()

        print("\nPASS: Valid summary generated")
        print(result.model_dump_json(indent=2))
        # تست 2: بررسی تنظیمات درخواست LiteLLM
@pytest.mark.asyncio
async def test_request_configuration(
    conflict_state,
    valid_summary,
):

    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        mock_post.return_value = create_mock_response(
            valid_summary
        )

        await summarize_conflict(conflict_state)

        mock_post.assert_awaited_once()

        url = mock_post.call_args.args[0]

        payload = mock_post.call_args.kwargs["json"]

        assert url == (
            "http://localhost:4000/chat/completions"
        )

        assert payload["temperature"] == 0

        assert payload["model"] == "mock-summary-model"

        assert payload["response_format"] == {
            "type": "json_object"
        }

        assert payload["messages"][0]["role"] == "system"

        assert (
            payload["messages"][0]["content"]
            == CONFLICT_SUMMARY_SYSTEM_PROMPT
        )

        assert payload["messages"][1]["role"] == "user"

        user_data = json.loads(
            payload["messages"][1]["content"]
        )

        assert user_data["messages"] == [
            {
                "agent": "developer",
                "content": "The application is ready.",
            },
            {
                "agent": "tester",
                "content": "A critical bug was found.",
            },
        ]

        print("\nPASS: LiteLLM gateway verified")
        print("Model:", payload["model"])
        print("Temperature:", payload["temperature"])
        print("Response format:", payload["response_format"])
        
        
      # تست 3: جلوگیری از ورود تعارض قبلی
def test_latest_conflict_only(conflict_state):

    old_messages = [
        {
            "type": "ai",
            "data": {
                "name": "developer",
                "content": "Old developer message",
            },
        },
        {
            "type": "ai",
            "data": {
                "name": "tester",
                "content": "Old tester message",
            },
        },
    ]

    state = {
        **conflict_state,
        "messages": (
            old_messages
            + conflict_state["messages"]
        ),
    }

    messages = extract_conflict_messages(state)

    assert len(messages) == 2

    assert messages[0]["agent"] == "developer"

    assert messages[1]["agent"] == "tester"

    assert all(
        "Old" not in message["content"]
        for message in messages
    )

    print("\nPASS: Previous conflict excluded")
    print("Messages selected:", len(messages))
    
    # تست 4: مدیریت خروجی نامعتبر مدل
@pytest.mark.asyncio
async def test_invalid_llm_response(
    conflict_state,
    valid_summary,
):

    invalid_summary = {
        **valid_summary,
        "agent_a_position": (
            "First sentence. "
            "Second sentence. "
            "Third sentence."
        ),
    }

    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        mock_post.return_value = create_mock_response(
            invalid_summary
        )

        result = await summarize_conflict(
            conflict_state
        )

        mock_post.assert_awaited_once()

        assert result == fallback_summary()

        print("\nPASS: Invalid LLM response rejected")
        print("PASS: Fallback returned")
        
        # تست 5: مدیریت Timeout مدل زبانی
@pytest.mark.asyncio
async def test_llm_timeout(conflict_state):

    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        mock_post.side_effect = httpx.ReadTimeout(
            "LiteLLM request timed out"
        )

        result = await summarize_conflict(
            conflict_state
        )

        mock_post.assert_awaited_once()

        assert result == fallback_summary()

        assert isinstance(
            result,
            ConflictSummarySchema,
        )

        print("\nPASS: LLM timeout handled")
        print("PASS: Valid fallback generated")
        
        # تست 6: جلوگیری از درخواست غیرضروری به مدل
@pytest.mark.asyncio
async def test_missing_messages():

    state = {
        "messages": [],
    }

    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        result = await summarize_conflict(state)

        mock_post.assert_not_awaited()

        assert result == fallback_summary()

        print("\nPASS: Empty messages handled")
        print("PASS: No unnecessary LLM request")
        
        # تست 7: ذخیره خلاصه در دیتابیس واقعی
@pytest.mark.asyncio
async def test_save_conflict_summary(
    project,
    valid_summary,
):

    pool, project_id, run_id = project

    activities = SnapshotActivities(pool)

    # اجرای واقعی گراف تا رسیدن به بن‌بست
    state = await run_graph_activity(
        "Write a calculator"
    )

    assert state["status"] == "human_mediation"

    # بررسی نام عامل‌ها در State واقعی
    messages = extract_conflict_messages(state)

    assert {
        message["agent"]
        for message in messages
    } == {"developer", "tester"}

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

    assert "conflict_summary" not in before

    # شبیه‌سازی پاسخ مدل و اجرای Activity واقعی
    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        mock_post.return_value = create_mock_response(
            valid_summary
        )

        await activities.summarize_freeze(
            snapshot_id
        )

        mock_post.assert_awaited_once()

    # دریافت اطلاعات بعد از خلاصه‌سازی
    after = json.loads(
        await pool.fetchval(
            """
            SELECT state_data
            FROM execution_states
            WHERE id = $1
            """,
            snapshot_id,
        )
    )

    assert "conflict_summary" in after

    assert after["conflict_summary"] == valid_summary

    # بررسی حفظ تمام اطلاعات قبلی
    assert after == {
        **before,
        "conflict_summary": valid_summary,
    }

    # بررسی حفظ وضعیت فریز
    assert after["status"] == "Waiting_for_Human"

    print("\nPASS: Conflict summary saved in JSONB")
    print("Snapshot ID:", snapshot_id)
    print("PASS: Original state preserved")
    print("PASS: Freeze status preserved")

    print(
        json.dumps(
            after["conflict_summary"],
            ensure_ascii=False,
            indent=2,
        )
    )
    
    # تست 8: جلوگیری از فراخوانی مجدد مدل
@pytest.mark.asyncio
async def test_summary_cache(
    project,
    valid_summary,
):

    pool, project_id, run_id = project

    activities = SnapshotActivities(pool)

    state = await run_graph_activity(
        "Write a calculator"
    )

    snapshot_id = await activities.save_freeze(
        project_id,
        run_id,
        1,
        state,
    )

    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        mock_post.return_value = create_mock_response(
            valid_summary
        )

        # اجرای اول
        await activities.summarize_freeze(
            snapshot_id
        )

        assert mock_post.await_count == 1

        # اجرای مجدد برای همان Snapshot
        await activities.summarize_freeze(
            snapshot_id
        )

        # اجرای سوم
        await activities.summarize_freeze(
            snapshot_id
        )

        # مدل فقط یک بار باید فراخوانی شده باشد
        mock_post.assert_awaited_once()

        saved_summary = await pool.fetchval(
            """
            SELECT state_data->'conflict_summary'
            FROM execution_states
            WHERE id = $1
            """,
            snapshot_id,
        )

        assert json.loads(saved_summary) == valid_summary

        print("\nPASS: Conflict summary cached")
        print("Activity executions: 3")
        print("LLM requests:", mock_post.await_count)
        print("PASS: No duplicate token consumption")
        
        # تست 9: حفظ عملکرد Retry بعد از ذخیره خلاصه
@pytest.mark.asyncio
async def test_snapshot_retry_after_summary(
    project,
    valid_summary,
):

    pool, project_id, run_id = project

    activities = SnapshotActivities(pool)

    state = await run_graph_activity(
        "Write a calculator"
    )

    # ذخیره اولیه Snapshot
    first_id = await activities.save_freeze(
        project_id,
        run_id,
        1,
        state,
    )

    # ذخیره خلاصه تعارض
    with patch(
        "app.core.conflict_summarizer.httpx.AsyncClient.post",
        new_callable=AsyncMock,
    ) as mock_post:

        mock_post.return_value = create_mock_response(
            valid_summary
        )

        await activities.summarize_freeze(
            first_id
        )

        mock_post.assert_awaited_once()

    # شبیه‌سازی Retry همان فریز
    second_id = await activities.save_freeze(
        project_id,
        run_id,
        1,
        state,
    )

    # همان Snapshot قبلی باید برگردد
    assert first_id == second_id

    # بررسی تعداد Snapshotها
    count = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM execution_states
        WHERE project_id = $1
          AND workflow_run_id = $2
          AND freeze_seq = $3
        """,
        project_id,
        run_id,
        1,
    )

    assert count == 1

    # بررسی حفظ خلاصه قبلی
    saved_summary = await pool.fetchval(
        """
        SELECT state_data->'conflict_summary'
        FROM execution_states
        WHERE id = $1
        """,
        first_id,
    )

    assert json.loads(saved_summary) == valid_summary

    # بررسی جلوگیری از Snapshot واقعاً متفاوت
    changed_state = {
        **state,
        "iteration_count": 99,
    }

    with pytest.raises(
        ValueError,
        match="Conflicting snapshot",
    ):

        await activities.save_freeze(
            project_id,
            run_id,
            1,
            changed_state,
        )

    print("\nPASS: Snapshot retry successful")
    print("First snapshot ID:", first_id)
    print("Retry snapshot ID:", second_id)
    print("Snapshot count:", count)
    print("PASS: Cached summary preserved")
    print("PASS: Conflicting snapshot rejected")
        