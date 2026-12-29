import json
import os

import pytest

from activities import (
    SnapshotActivities,
    run_graph_activity,
)

from tests.test_project_status import project  # noqa: F401

from tests.test_mediation_e2e import (
    live_api,
    project_stream,
    expect_transition,
)


# تست مستقل SSE همراه با خلاصه‌سازی تعارض
@pytest.mark.asyncio
async def test_sse_stream_continuous_data(
    project,
    monkeypatch,
    mock_conflict_summarizer,
):

    pool, project_id, run_id = project

    mock_service, summaries = mock_conflict_summarizer

    # استفاده از دیتابیس آزمایشی
    monkeypatch.setenv(
        "DATABASE_URL",
        os.environ["TEST_DATABASE_URL"],
    )

    monkeypatch.setenv(
        "MAX_ITERATIONS",
        "3",
    )

    activities = SnapshotActivities(pool)

    # اجرای FastAPI روی پورت آزاد
    async with (
        live_api() as http,
        project_stream(http, project_id) as lines,
    ):

        print("\n--- SSE AND CONFLICT SUMMARY TEST ---")

        print("Project ID:", project_id)

        # اجرای گراف تا رسیدن به بن‌بست
        state = await run_graph_activity(
            "Write a calculator"
        )

        assert state["status"] == "human_mediation"

        assert state["iteration_count"] == 3

        print("PASS: Deadlock detected")

        # ذخیره Snapshot و انتشار ACTION_REQUIRED
        snapshot_id = await activities.save_freeze(
            project_id,
            run_id,
            1,
            state,
        )

        print("Snapshot ID:", snapshot_id)

        # دریافت اطلاعات چک‌پوینت
        data = await pool.fetchval(
            """
            SELECT state_data
            FROM execution_states
            WHERE id = $1
            """,
            snapshot_id,
        )

        frozen_state = json.loads(data)

        # بررسی دریافت رویداد فریز
        action_event = await expect_transition(
            lines,
            project_id,
            snapshot_id,
            frozen_state=frozen_state,
        )

        assert action_event["type"] == "ACTION_REQUIRED"

        assert (
            action_event["execution_state_id"]
            == snapshot_id
        )

        print("PASS: ACTION_REQUIRED received")

        # اجرای خلاصه‌سازی
        await activities.summarize_freeze(
            snapshot_id
        )

        # بررسی ذخیره خلاصه در JSONB
        saved_summary = await pool.fetchval(
            """
            SELECT state_data->'conflict_summary'
            FROM execution_states
            WHERE id = $1
            """,
            snapshot_id,
        )

        assert saved_summary is not None

        assert (
            json.loads(saved_summary)
            == summaries[0].model_dump()
        )

        assert mock_service.await_count == 1

        print("PASS: Summary stored successfully")

        # بررسی Cache
        await activities.summarize_freeze(
            snapshot_id
        )

        assert mock_service.await_count == 1

        print("PASS: Cached summary reused")

        # تغییر وضعیت پروژه و انتشار RESUMED
        await activities.set_project_status(
            project_id,
            "Running",
            snapshot_id,
        )

        # دریافت رویداد Resume
        resumed_event = await expect_transition(
            lines,
            project_id,
            snapshot_id,
        )

        assert resumed_event["type"] == "RESUMED"

        assert resumed_event["status"] == "Running"

        print("PASS: RESUMED received")

        # بررسی وضعیت نهایی پروژه
        status = await pool.fetchval(
            """
            SELECT status
            FROM projects
            WHERE id = $1
            """,
            project_id,
        )

        assert status == "Running"

        assert mock_service.await_count == 1

        print("PASS: SSE flow preserved")
        print("PASS: No duplicate summarization")

        print("\n--- FINAL SSE RESULT ---")
        print("Transition events received: 2")
        print("Summarizer calls:", mock_service.await_count)
        print("Project status:", status)