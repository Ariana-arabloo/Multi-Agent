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

from app.mediation_socket import MediationEvent


logger = logging.getLogger(__name__)


router = APIRouter()


CHECK_INTERVAL = 10


# دریافت وضعیت فریز و تصمیم ثبت‌شده
MEDIATION_STATE = """
SELECT
    s.id,
    s.ready,
    h.status,
    h.decision->>'action' AS action,
    h.decided_by,

    (
        p.status = $2
        AND s.phase = $2
        AND latest.id = s.id
    ) AS active

FROM projects p

JOIN LATERAL (

    SELECT id

    FROM execution_states

    WHERE project_id = p.id
      AND workflow_run_id IS NOT NULL

    ORDER BY id DESC

    LIMIT 1

) latest ON TRUE

JOIN LATERAL (

    SELECT
        id,

        state_data->>'status' AS phase,

        jsonb_typeof(
            state_data->'conflict_summary'
        ) = 'object' AS ready

    FROM execution_states

    WHERE project_id = p.id
      AND id = COALESCE(
          $3::integer,
          latest.id
      )

) s ON TRUE

LEFT JOIN human_interventions h
    ON h.execution_state_id = s.id

WHERE p.id = $1
"""


# دریافت وضعیت داوری از PostgreSQL
async def read_state(
    pool,
    project_id: int,
    snapshot_id: int | None = None,
):

    if not 0 < project_id <= 2147483647:
        return None

    async with asyncio.timeout(5):

        return await pool.fetchrow(
            MEDIATION_STATE,
            project_id,
            WAITING_FOR_HUMAN,
            snapshot_id,
        )


# مدیریت پیام‌های هر اتصال و جلوگیری از ارسال تکراری
class MediationPanel:

    def __init__(
        self,
        ws: WebSocket,
    ):

        self.ws = ws

        self.lock = asyncio.Lock()

        self.alerted = False

        self.resolved = False

    # ارسال پیام به کاربر
    async def send_json(
        self,
        payload: dict,
    ) -> None:

        async with self.lock:

            if self.resolved:
                return

            if (
                self.ws.application_state
                != WebSocketState.CONNECTED
            ):
                return

            alert = (
                payload["type"] == "MEDIATION_ALERT"
            )

            # جلوگیری از ارسال تکراری هشدار
            if alert and self.alerted:
                return

            await asyncio.wait_for(
                self.ws.send_json(payload),
                timeout=2,
            )

            if alert:

                self.alerted = True

            else:

                self.resolved = True

    # بستن امن اتصال
    async def close(
        self,
        code: int = 1000,
        reason: str = "",
    ) -> None:

        async with self.lock:

            if (
                self.ws.application_state
                != WebSocketState.CONNECTED
            ):
                return

            with suppress(
                WebSocketDisconnect,
                RuntimeError,
                OSError,
                TimeoutError,
            ):

                await asyncio.wait_for(
                    self.ws.close(
                        code=1000 if self.resolved else code,
                        reason="" if self.resolved else reason,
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

    pool = getattr(
        state,
        "mediation_pool",
        None,
    )

    manager = getattr(
        state,
        "mediation_manager",
        None,
    )

    panel = MediationPanel(ws)

    snapshot_id = None

    try:

        if pool is None or manager is None:

            await ws.accept()

            await panel.close(
                1011,
                "Mediation unavailable",
            )

            return

        # بررسی وضعیت پروژه هنگام Handshake
        row = await read_state(
            pool,
            project_id,
        )

        await ws.accept()

        # جلوگیری از اتصال بدون داوری فعال
        if (
            row is None
            or not row["active"]
            or row["status"] is not None
        ):

            await panel.close(
                4000,
                "No active mediation",
            )

            return

        snapshot_id = row["id"]

        # ثبت اتصال و فعال شدن Listener
        await manager.connect(
            project_id,
            snapshot_id,
            panel,
        )

        # بررسی مجدد بعد از آماده شدن Redis
        while (
            ws.application_state
            == WebSocketState.CONNECTED
        ):

            row = await read_state(
                pool,
                project_id,
                snapshot_id,
            )

            # بازیابی پیام پایان داوری در صورت از دست رفتن رویداد Redis
            if row and row["status"] == "sent":

                event = MediationEvent(
                    type="CONFLICT_RESOLVED",
                    project_id=project_id,
                    execution_state_id=snapshot_id,
                    decision_type=row["action"],
                    decided_by=row["decided_by"],
                )

                await panel.send_json(
                    event.model_dump(
                        exclude_none=True
                    )
                )

                await panel.close(
                    1000,
                )

                return

            # پایان فریز یا تغییر وضعیت پروژه
            if row is None or not row["active"]:

                await panel.close(
                    4000,
                    "No active mediation",
                )

                return

            # ارسال هشدار به کاربری که دیرتر متصل شده
            if (
                row["ready"]
                and row["status"] is None
                and not panel.alerted
            ):

                event = MediationEvent(
                    type="MEDIATION_ALERT",
                    project_id=project_id,
                    execution_state_id=snapshot_id,
                )

                await panel.send_json(
                    event.model_dump(
                        exclude_none=True
                    )
                )

            try:

                # Ping/Pong توسط Uvicorn مدیریت می‌شود
                message = await asyncio.wait_for(
                    ws.receive(),
                    timeout=CHECK_INTERVAL,
                )

            except TimeoutError:

                continue

            if message["type"] == "websocket.disconnect":

                return

            # پیام‌های پشتیبانی‌نشده کاربر
            await panel.close(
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

        if ws.application_state == WebSocketState.CONNECTING:

            with suppress(
                WebSocketDisconnect,
                RuntimeError,
                OSError,
            ):

                await ws.accept()

        await panel.close(
            1011,
            "Mediation unavailable",
        )

    finally:

        # پاک‌سازی اتصال
        if snapshot_id is not None:

            await manager.disconnect(
                project_id,
                snapshot_id,
                panel,
            )