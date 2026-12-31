import asyncio
import json
import os

import pytest
import pytest_asyncio

from websockets.asyncio.client import connect

from app.main import app

from app import mediation_ws

from app.snapshots import save_snapshot

from app.mediation_socket import (
    MediationEvent,
    channel,
)

from tests.test_project_status import project  # noqa: F401

from tests.test_mediation_e2e import live_api


pytestmark = pytest.mark.asyncio


# آماده‌سازی سرور واقعی FastAPI
@pytest_asyncio.fixture
async def ws_server(
    project,
    monkeypatch,
):

    pool, project_id, run_id = project

    database_url = os.environ["TEST_DATABASE_URL"]

    redis_url = os.environ["TEST_REDIS_URL"]

    database = await pool.fetchval(
        "SELECT current_database()"
    )

    assert database == "freeze_test"

    monkeypatch.setenv(
        "DATABASE_URL",
        database_url,
    )

    monkeypatch.setenv(
        "REDIS_URL",
        redis_url,
    )

    # کاهش فاصله بررسی وضعیت فقط در محیط تست
    monkeypatch.setattr(
        mediation_ws,
        "CHECK_INTERVAL",
        0.2,
    )

    async with live_api() as http:

        port = http.base_url.port

        url = (
            f"ws://127.0.0.1:{port}"
            f"/ws/projects/{project_id}/mediation"
        )

        manager = app.state.mediation_manager

        yield pool, project_id, run_id, url, manager


# ایجاد فریز آزمایشی
async def create_freeze(
    pool,
    project_id,
    run_id,
    seq=1,
):

    return await save_snapshot(
        pool,
        project_id,
        run_id,
        seq,
        {
            "iteration_count": 3,
            "source_node": "developer",
            "target_node": "tester",
        },
        workflow_id=f"project-{project_id}",
    )


# انتظار برای آماده شدن Listener
async def wait_connected(
    manager,
    key,
):

    async with asyncio.timeout(5):

        while True:

            room = manager._rooms.get(key)

            if (
                room is not None
                and room.ready.done()
                and not room.ready.cancelled()
                and room.ready.exception() is None
            ):

                return

            await asyncio.sleep(0.01)


# انتظار برای پاک‌سازی Room
async def wait_cleanup(
    manager,
    key,
):

    async with asyncio.timeout(5):

        while key in manager._rooms:

            await asyncio.sleep(0.01)

        while (
            await manager.redis.pubsub_numsub(key)
        )[0][1] != 0:

            await asyncio.sleep(0.01)


# تست ۱ - جلوگیری از اتصال پروژه در حال اجرا
async def test_running_project_rejected(
    ws_server,
):

    pool, project_id, run_id, url, manager = ws_server

    async with connect(
        url,
        proxy=None,
    ) as ws:

        await asyncio.wait_for(
            ws.wait_closed(),
            timeout=5,
        )

        assert ws.close_code == 4000

        assert ws.close_reason == "No active mediation"

    assert not manager._rooms

    print("PASS: Running project rejected")
    print("Close code: 4000")


# تست ۲ - اتصال موفق پروژه فریز شده
async def test_waiting_project_connected(
    ws_server,
):

    pool, project_id, run_id, url, manager = ws_server

    snapshot_id = await create_freeze(
        pool,
        project_id,
        run_id,
    )

    key = channel(
        project_id,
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

        assert key in manager._rooms

        assert len(
            manager._rooms[key].sockets
        ) == 1

        # انتشار هشدار آزمایشی
        await manager.publish(
            MediationEvent(
                type="MEDIATION_ALERT",
                project_id=project_id,
                execution_state_id=snapshot_id,
            )
        )

        message = json.loads(
            await asyncio.wait_for(
                ws.recv(),
                timeout=5,
            )
        )

        assert message["type"] == "MEDIATION_ALERT"

        assert message["project_id"] == project_id

        assert (
            message["execution_state_id"]
            == snapshot_id
        )

        print("PASS: Waiting project connected")
        print("PASS: MEDIATION_ALERT received")


# تست ۳ - بررسی Ping/Pong واقعی
async def test_websocket_ping_pong(
    ws_server,
):

    pool, project_id, run_id, url, manager = ws_server

    snapshot_id = await create_freeze(
        pool,
        project_id,
        run_id,
    )

    key = channel(
        project_id,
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

        # ارسال Ping واقعی پروتکل WebSocket
        pong_waiter = await ws.ping()

        await asyncio.wait_for(
            pong_waiter,
            timeout=5,
        )

        assert ws.close_code is None

        print("PASS: WebSocket Ping/Pong successful")


# تست ۴ - پاک‌سازی بعد از خروج کاربر
async def test_client_disconnect_cleanup(
    ws_server,
):

    pool, project_id, run_id, url, manager = ws_server

    snapshot_id = await create_freeze(
        pool,
        project_id,
        run_id,
    )

    key = channel(
        project_id,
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

        assert key in manager._rooms

        await ws.close()

    await wait_cleanup(
        manager,
        key,
    )

    assert key not in manager._rooms

    print("PASS: Client disconnected")
    print("PASS: Redis subscription released")


# تست ۵ - بستن اتصال بعد از تغییر وضعیت پروژه
async def test_project_resumed_disconnect(
    ws_server,
):

    pool, project_id, run_id, url, manager = ws_server

    snapshot_id = await create_freeze(
        pool,
        project_id,
        run_id,
    )

    key = channel(
        project_id,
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

        # شبیه‌سازی ادامه اجرای پروژه
        await pool.execute(
            """
            UPDATE projects
            SET status = 'Running',
                paused_at = NULL
            WHERE id = $1
            """,
            project_id,
        )

        await asyncio.wait_for(
            ws.wait_closed(),
            timeout=5,
        )

        assert ws.close_code == 4000

        assert ws.close_reason == "No active mediation"

    await wait_cleanup(
        manager,
        key,
    )

    print("PASS: Running status detected")
    print("PASS: WebSocket closed automatically")


# تست ۶ - دریافت پیام حل تعارض و بسته شدن استاندارد
async def test_conflict_resolved_disconnect(
    ws_server,
):

    pool, project_id, run_id, url, manager = ws_server

    snapshot_id = await create_freeze(
        pool,
        project_id,
        run_id,
    )

    key = channel(
        project_id,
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

        await manager.publish(
            MediationEvent(
                type="CONFLICT_RESOLVED",
                project_id=project_id,
                execution_state_id=snapshot_id,
                decision_type="accept_risk",
                decided_by=42,
            )
        )

        message = json.loads(
            await asyncio.wait_for(
                ws.recv(),
                timeout=5,
            )
        )

        assert message["type"] == "CONFLICT_RESOLVED"

        assert message["decision_type"] == "accept_risk"

        assert message["decided_by"] == 42

        await asyncio.wait_for(
            ws.wait_closed(),
            timeout=5,
        )

        assert ws.close_code == 1000

    await wait_cleanup(
        manager,
        key,
    )

    print("PASS: CONFLICT_RESOLVED received")
    print("PASS: Graceful disconnect with code 1000")


# تست ۷ - جلوگیری از اتصال به پروژه ناموجود
async def test_missing_project_rejected(
    ws_server,
):

    pool, project_id, run_id, url, manager = ws_server

    missing_id = await pool.fetchval(
        """
        SELECT COALESCE(MAX(id), 0)::bigint + 1
        FROM projects
        """
    )

    missing_url = url.replace(
        f"/projects/{project_id}/",
        f"/projects/{missing_id}/",
    )

    async with connect(
        missing_url,
        proxy=None,
    ) as ws:

        await asyncio.wait_for(
            ws.wait_closed(),
            timeout=5,
        )

        assert ws.close_code == 4000

        assert ws.close_reason == "No active mediation"

    assert not manager._rooms

    print("PASS: Missing project rejected")