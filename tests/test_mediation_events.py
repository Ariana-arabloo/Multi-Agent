import asyncio
import json
import os

from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio

from websockets.asyncio.client import connect

from activities import SnapshotActivities

from app.main import app

from app import mediation_api

from app.snapshots import save_snapshot

from app.mediation_socket import channel

from tests.test_project_status import project  # noqa: F401

from tests.test_mediation_e2e import live_api


pytestmark = pytest.mark.asyncio


# ایجاد فریز آزمایشی
async def create_freeze(
    pool,
    project_id,
    run_id,
):

    return await save_snapshot(
        pool,
        project_id,
        run_id,
        1,
        {
            "messages": [],
            "iteration_count": 3,
            "status": "human_mediation",
            "source_node": "developer",
            "target_node": "tester",
        },
        workflow_id=f"project-{project_id}",
    )


# انتظار برای آماده شدن اتصال WebSocket
async def wait_connected(
    manager,
    key,
    count=1,
):

    async with asyncio.timeout(5):

        while True:

            room = manager._rooms.get(key)

            if (
                room is not None
                and room.ready.done()
                and not room.ready.cancelled()
                and room.ready.exception() is None
                and len(room.sockets) == count
            ):

                return

            await asyncio.sleep(0.01)


# دریافت پیام WebSocket
async def receive_event(ws):

    message = await asyncio.wait_for(
        ws.recv(),
        timeout=5,
    )

    return json.loads(message)


# آماده‌سازی سرور و سرویس‌های آزمایشی
@pytest_asyncio.fixture
async def mediation_server(
    project,
    monkeypatch,
):

    pool, project_id, run_id = project

    # اطمینان از استفاده از دیتابیس تست
    database = await pool.fetchval(
        "SELECT current_database()"
    )

    assert database == "freeze_test"

    # جلوگیری از پردازش تصمیم‌های باقی‌مانده قبلی
    pending = await pool.fetchval(
        """
        SELECT COUNT(*)
        FROM human_interventions
        WHERE status = 'pending'
        """
    )

    assert pending == 0, "Previous pending decisions exist"

    # تنظیم آدرس دیتابیس و Redis
    monkeypatch.setenv(
        "DATABASE_URL",
        os.environ["TEST_DATABASE_URL"],
    )

    monkeypatch.setenv(
        "REDIS_URL",
        os.environ["TEST_REDIS_URL"],
    )

    # شبیه‌سازی Temporal
    temporal = Mock()

    signal = AsyncMock()

    temporal.get_workflow_handle.return_value.signal = signal

    client_class = Mock()

    client_class.connect = AsyncMock(
        return_value=temporal
    )

    monkeypatch.setattr(
        mediation_api,
        "Client",
        client_class,
    )

    # شبیه‌سازی شناسه تصمیم‌گیرنده
    monkeypatch.setattr(
        mediation_api,
        "actor_id",
        lambda request: "42",
    )

    try:

        # اجرای واقعی FastAPI
        async with live_api() as http:

            port = http.base_url.port

            url = (
                f"ws://127.0.0.1:{port}"
                f"/ws/projects/{project_id}/mediation"
            )

            manager = app.state.mediation_manager

            yield (
                pool,
                project_id,
                run_id,
                url,
                manager,
                http,
                signal,
            )

    finally:

        # پاک‌سازی تصمیم‌های همین پروژه آزمایشی
        await pool.execute(
            """
            DELETE FROM human_interventions
            WHERE project_id = $1
            """,
            project_id,
        )


# تست ۱ - انتشار هشدار بعد از آماده شدن خلاصه
async def test_alert_after_summary(
    mediation_server,
    mock_conflict_summarizer,
):

    (
        pool,
        pid,
        run_id,
        url,
        manager,
        http,
        signal,
    ) = mediation_server

    snapshot_id = await create_freeze(
        pool,
        pid,
        run_id,
    )

    activities = SnapshotActivities(pool)

    key = channel(
        pid,
        snapshot_id,
    )

    async with connect(
        url,
        proxy=None,
    ) as ws:

        await wait_connected(
            manager,
            key,
        )

        # اجرای خلاصه‌سازی تعارض
        await activities.summarize_freeze(
            snapshot_id
        )

        # دریافت هشدار از WebSocket
        event = await receive_event(ws)

        assert event["type"] == "MEDIATION_ALERT"

        assert event["project_id"] == pid

        assert (
            event["execution_state_id"]
            == snapshot_id
        )

        # بررسی ذخیره خلاصه در دیتابیس
        summary = await pool.fetchval(
            """
            SELECT state_data->'conflict_summary'
            FROM execution_states
            WHERE id = $1
            """,
            snapshot_id,
        )

        assert summary is not None

        print("PASS: Summary saved")
        print("PASS: MEDIATION_ALERT received")


# تست ۲ - دریافت هشدار توسط کاربر دیرتر متصل‌شده
async def test_late_connection_alert(
    mediation_server,
    mock_conflict_summarizer,
):

    (
        pool,
        pid,
        run_id,
        url,
        manager,
        http,
        signal,
    ) = mediation_server

    snapshot_id = await create_freeze(
        pool,
        pid,
        run_id,
    )

    activities = SnapshotActivities(pool)

    # ذخیره خلاصه قبل از اتصال کاربر
    await activities.summarize_freeze(
        snapshot_id
    )

    # اتصال بعد از آماده شدن خلاصه
    async with connect(
        url,
        proxy=None,
    ) as ws:

        event = await receive_event(ws)

        assert event["type"] == "MEDIATION_ALERT"

        assert event["project_id"] == pid

        assert (
            event["execution_state_id"]
            == snapshot_id
        )

        print("PASS: Late connection received alert")


# تست ۳ - ثبت تصمیم و اطلاع‌رسانی به دو کاربر
async def test_post_resolves_two_clients(
    mediation_server,
):

    (
        pool,
        pid,
        run_id,
        url,
        manager,
        http,
        signal,
    ) = mediation_server

    snapshot_id = await create_freeze(
        pool,
        pid,
        run_id,
    )

    key = channel(
        pid,
        snapshot_id,
    )

    # اتصال هم‌زمان دو کاربر
    async with (
        connect(url, proxy=None) as first,
        connect(url, proxy=None) as second,
    ):

        await wait_connected(
            manager,
            key,
            count=2,
        )

        print("PASS: Two clients connected")

        # ثبت تصمیم واقعی از طریق HTTP
        response = await http.post(
            f"/api/v1/projects/{pid}/mediate",
            json={
                "action": "accept_risk",
            },
            headers={
                "X-Execution-State-Id": str(snapshot_id)
            },
        )

        assert response.status_code == 202

        print("PASS: Decision accepted - HTTP 202")

        # بررسی دریافت پیام پایان توسط هر دو کاربر
        for ws in (first, second):

            event = await receive_event(ws)

            assert event["type"] == "CONFLICT_RESOLVED"

            assert event["project_id"] == pid

            assert (
                event["execution_state_id"]
                == snapshot_id
            )

            assert (
                event["decision_type"]
                == "accept_risk"
            )

            assert event["decided_by"] == "42"

            # بررسی بسته شدن استاندارد اتصال
            await asyncio.wait_for(
                ws.wait_closed(),
                timeout=5,
            )

            assert ws.close_code == 1000

        # بررسی ارسال یک‌باره Signal
        signal.assert_awaited_once()

        # بررسی اطلاعات ذخیره‌شده در PostgreSQL
        row = await pool.fetchrow(
            """
            SELECT
                status,
                decided_by

            FROM human_interventions

            WHERE execution_state_id = $1
            """,
            snapshot_id,
        )

        assert row["status"] == "sent"

        assert row["decided_by"] == "42"

        print("PASS: Mock Temporal signal delivered")
        print("PASS: Both clients received CONFLICT_RESOLVED")
        print("PASS: Decision maker ID preserved")
        print("PASS: Both sockets closed with code 1000")


# تست ۴ - جلوگیری از اعلام پایان هنگام شکست Signal
async def test_failed_signal_keeps_socket_open(
    mediation_server,
):

    (
        pool,
        pid,
        run_id,
        url,
        manager,
        http,
        signal,
    ) = mediation_server

    # شبیه‌سازی خطای Temporal
    signal.side_effect = TimeoutError(
        "Temporal unavailable"
    )

    snapshot_id = await create_freeze(
        pool,
        pid,
        run_id,
    )

    key = channel(
        pid,
        snapshot_id,
    )

    async with connect(
        url,
        proxy=None,
    ) as ws:

        await wait_connected(
            manager,
            key,
        )

        response = await http.post(
            f"/api/v1/projects/{pid}/mediate",
            json={
                "action": "accept_risk",
            },
        )

        assert response.status_code == 202

        # انتظار برای تلاش ارسال Signal
        async with asyncio.timeout(5):

            while signal.await_count == 0:

                await asyncio.sleep(0.01)

        # نباید پیام پایان داوری ارسال شود
        with pytest.raises(TimeoutError):

            await asyncio.wait_for(
                ws.recv(),
                timeout=0.5,
            )

        # اتصال باید باز باقی بماند
        assert ws.close_code is None

        status = await pool.fetchval(
            """
            SELECT status
            FROM human_interventions
            WHERE execution_state_id = $1
            """,
            snapshot_id,
        )

        assert status == "pending"

        print("PASS: Failed signal kept decision pending")
        print("PASS: No false resolution event")
        print("PASS: WebSocket remained open")


# تست ۵ - خرابی Redis نباید باعث تکرار Signal شود
async def test_redis_failure_preserves_sent_status(
    mediation_server,
    monkeypatch,
):

    (
        pool,
        pid,
        run_id,
        url,
        manager,
        http,
        signal,
    ) = mediation_server

    snapshot_id = await create_freeze(
        pool,
        pid,
        run_id,
    )

    # شبیه‌سازی خرابی انتشار پیام Redis
    failed_publish = AsyncMock(
        side_effect=ConnectionError(
            "Redis unavailable"
        )
    )

    monkeypatch.setattr(
        manager,
        "publish",
        failed_publish,
    )

    response = await http.post(
        f"/api/v1/projects/{pid}/mediate",
        json={
            "action": "accept_risk",
        },
    )

    assert response.status_code == 202

    # انتظار برای تلاش انتشار پیام
    async with asyncio.timeout(5):

        while failed_publish.await_count == 0:

            await asyncio.sleep(0.01)

    # بررسی حفظ وضعیت ارسال موفق Signal
    status = await pool.fetchval(
        """
        SELECT status
        FROM human_interventions
        WHERE execution_state_id = $1
        """,
        snapshot_id,
    )

    assert status == "sent"

    signal.assert_awaited_once()

    failed_publish.assert_awaited_once()

    print("PASS: Redis failure preserved sent status")
    print("PASS: Temporal signal was sent once")


# تست ۶ - جلوگیری از انتشار هشدار تکراری
async def test_cached_summary_no_duplicate_alert(
    mediation_server,
    mock_conflict_summarizer,
    monkeypatch,
):

    (
        pool,
        pid,
        run_id,
        url,
        manager,
        http,
        signal,
    ) = mediation_server

    mock_service, summaries = mock_conflict_summarizer

    snapshot_id = await create_freeze(
        pool,
        pid,
        run_id,
    )

    activities = SnapshotActivities(pool)

    # بررسی تعداد دفعات انتشار هشدار
    publish = AsyncMock()

    monkeypatch.setattr(
        "activities.publish_mediation_alert",
        publish,
    )

    # اجرای دوباره خلاصه‌سازی برای یک Snapshot
    await activities.summarize_freeze(
        snapshot_id
    )

    await activities.summarize_freeze(
        snapshot_id
    )

    # مدل فقط یک بار فراخوانی شود
    assert mock_service.await_count == 1

    # هشدار فقط یک بار منتشر شود
    publish.assert_awaited_once_with(
        pid,
        snapshot_id,
    )

    print("PASS: Cached summary reused")
    print("PASS: No duplicate mediation alert")