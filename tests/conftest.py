from unittest.mock import AsyncMock

import pytest

from schemas import ConflictSummarySchema


# خلاصه‌ساز آزمایشی مشترک برای تست‌های یکپارچه
@pytest.fixture
def mock_conflict_summarizer(monkeypatch):

    # خلاصه فریز اول
    first_summary = ConflictSummarySchema(
        one_line_summary=(
            "اختلاف درباره آماده بودن نسخه برای انتشار"
        ),
        conflict_topic="انتشار نسخه جدید",
        agent_a_name="developer",
        agent_a_position=(
            "توسعه‌دهنده نسخه را آماده انتشار می‌داند."
        ),
        agent_b_name="tester",
        agent_b_position=(
            "تستر وجود یک ایراد جدی را گزارش کرده است."
        ),
    )

    # خلاصه فریز دوم
    second_summary = ConflictSummarySchema(
        one_line_summary=(
            "اختلاف درباره رفع کامل ایراد گزارش‌شده"
        ),
        conflict_topic="بررسی اصلاحات جدید",
        agent_a_name="developer",
        agent_a_position=(
            "توسعه‌دهنده اعلام کرده ایراد برطرف شده است."
        ),
        agent_b_name="tester",
        agent_b_position=(
            "تستر معتقد است مشکل همچنان وجود دارد."
        ),
    )

    # خروجی مستقل برای هر فریز
    summaries = [
        first_summary,
        second_summary,
    ]

    # شبیه‌سازی تابع Async خلاصه‌ساز
    mock_service = AsyncMock(
        side_effect=summaries
    )

    # جایگزینی سرویس واقعی فقط در زمان تست
    monkeypatch.setattr(
        "activities.summarize_conflict",
        mock_service,
    )

    return mock_service, summaries