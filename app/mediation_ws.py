import asyncio
import logging

from contextlib import suppress

from fastapi import (
    APIRouter,
    WebSocket,
    WebSocketDisconnect,
)

from starlette.websockets import WebSocketState

from app.repositories.projects import WAITING_FOR_HUMAN


logger = logging.getLogger(__name__)


router = APIRouter()


# فاصله زمانی بررسی مجدد وضعیت پروژه
CHECK_INTERVAL = 10


# دریافت آخرین فریز فعال پروژه
ACTIVE_FREEZE = """
SELECT latest.id

FROM projects AS p

JOIN LATERAL (

    SELECT
        id,
        state_data ->> 'status' AS phase

    FROM execution_states

    WHERE project_id = p.id
      AND workflow_run_id IS NOT NULL

    ORDER BY id DESC

    LIMIT 1

) AS latest ON TRUE

WHERE p.id = $1

  AND p.status = $2

  AND latest.phase = $2

  AND NOT EXISTS (

      SELECT 1

      FROM human_interventions

      WHERE execution_state_id = latest.id

        AND ($3 OR status = 'sent')

  )
"""


# بررسی وجود داوری فعال
async def active_freeze(
    pool,
    project_id: int,
    joining: bool = False,
) -> int | None:

    # جلوگیری از شناسه نامعتبر
    if not 0 < project_id <= 2147483647:
        return None

    # محدود کردن زمان انتظار برای دیتابیس
    async with asyncio.timeout(5):

        return await pool.fetchval(
            ACTIVE_FREEZE,
            project_id,
            WAITING_FOR_HUMAN,
            joining,
        )


# بستن امن اتصال WebSocket
async def close_socket(
    ws: WebSocket,
    code: int,
    reason: str,
) -> None:

    if ws.application_state == WebSocketState.CONNECTED:

        with suppress(
            WebSocketDisconnect,
            RuntimeError,
            OSError,
            TimeoutError,
        ):

            await asyncio.wait_for(
                ws.close(
                    code=code,
                    reason=reason,
                ),
                timeout=2,
            )


# مسیر اختصاصی WebSocket پنل داوری
@router.websocket(
    "/ws/projects/{project_id}/mediation"
)
async def mediation_socket(
    ws: WebSocket,
    project_id: int,
):

    state = ws.app.state

    # استفاده از Pool دیتابیس موجود
    pool = getattr(
        state,
        "mediation_pool",
        None,
    )

    # استفاده از ConnectionManager زیرتسک اول
    manager = getattr(
        state,
        "mediation_manager",
        None,
    )

    registered = False

    freeze_id = None

    try:

        # بررسی آماده بودن سرویس‌های موردنیاز
        if pool is None or manager is None:

            await ws.accept()

            await close_socket(
                ws,
                1011,
                "Mediation unavailable",
            )

            return

        # بررسی وضعیت پروژه هنگام Handshake
        freeze_id = await active_freeze(
            pool,
            project_id,
            joining=True,
        )

        # پذیرش اتصال برای ارسال کد استاندارد Close
        await ws.accept()

        # جلوگیری از نگهداری اتصال بدون داوری فعال
        if freeze_id is None:

            await close_socket(
                ws,
                4000,
                "No active mediation",
            )

            return

        # ثبت اتصال در ConnectionManager
        await manager.connect(
            project_id,
            freeze_id,
            ws,
        )

        registered = True

        # بررسی وضعیت بعد از آماده شدن Redis
        # و ادامه بررسی در طول نشست فعال
        while (
            ws.application_state
            == WebSocketState.CONNECTED
        ):

            current_freeze = await active_freeze(
                pool,
                project_id,
            )

            # پایان داوری یا تغییر فریز
            if current_freeze != freeze_id:

                await close_socket(
                    ws,
                    4000,
                    "No active mediation",
                )

                return

            try:

                # انتظار برای قطع اتصال کاربر
                # Ping/Pong توسط Uvicorn مدیریت می‌شود
                message = await asyncio.wait_for(
                    ws.receive(),
                    timeout=CHECK_INTERVAL,
                )

            except TimeoutError:

                # بررسی مجدد وضعیت پروژه
                continue

            # خروج کاربر از پنل
            if message["type"] == "websocket.disconnect":

                return

            # جلوگیری از پیام‌های پشتیبانی‌نشده
            await close_socket(
                ws,
                1008,
                "Unexpected client message",
            )

            return

    except WebSocketDisconnect:

        logger.debug(
            "Mediation socket disconnected for project %s",
            project_id,
        )

    except Exception:

        logger.exception(
            "Mediation socket failed for project %s",
            project_id,
        )

        # مدیریت خطا قبل از پذیرش اتصال
        if ws.application_state == WebSocketState.CONNECTING:

            with suppress(
                WebSocketDisconnect,
                RuntimeError,
                OSError,
            ):

                await ws.accept()

        await close_socket(
            ws,
            1011,
            "Mediation unavailable",
        )

    finally:

        # پاک‌سازی اتصال برای جلوگیری از Memory Leak
        if registered:

            await manager.disconnect(
                project_id,
                freeze_id,
                ws,
            )