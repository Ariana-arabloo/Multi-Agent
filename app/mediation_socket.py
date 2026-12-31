import asyncio
import logging

from contextlib import suppress
from dataclasses import dataclass, field
from typing import Literal

from fastapi import WebSocket

from pydantic import (
    BaseModel,
    ConfigDict,
    PositiveInt,
    ValidationError,
)

from redis.asyncio import Redis


logger = logging.getLogger(__name__)


# ساختار پیام‌های WebSocket داوری
class MediationEvent(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
    )

    type: Literal[
        "MEDIATION_ALERT",
        "CONFLICT_RESOLVED",
    ]

    project_id: PositiveInt

    execution_state_id: PositiveInt

    decision_type: str | None = None

    decided_by: str | int | None = None


# ساخت کانال اختصاصی هر داوری
def channel(
    project_id: int,
    execution_state_id: int,
) -> str:

    return f"mediation:{project_id}:{execution_state_id}"


# نگهداری اتصال‌های فعال هر داوری
@dataclass
class _Room:

    ready: asyncio.Future

    sockets: set[WebSocket] = field(
        default_factory=set,
    )

    task: asyncio.Task = field(
        init=False,
    )


# بستن امن اتصال WebSocket
async def _close(
    ws: WebSocket,
    code: int,
) -> None:

    with suppress(Exception):

        await asyncio.wait_for(
            ws.close(code=code),
            timeout=2,
        )


# مدیریت اتصال‌های WebSocket داوری
class MediationConnectionManager:

    def __init__(
        self,
        redis: Redis,
    ):

        self.redis = redis

        self._tasks: set[asyncio.Task] = set()

        self._rooms: dict[str, _Room] = {}-

    # انتشار پیام داوری در Redis
    async def publish(
        self,
        event: MediationEvent,
    ) -> None:

        await self.redis.publish(
            channel(
                event.project_id,
                event.execution_state_id,
            ),
            event.model_dump_json(
                exclude_none=True,
            ),
        )

    # ثبت اتصال جدید کاربر
    async def connect(
        self,
        project_id: int,
        execution_state_id: int,
        ws: WebSocket,
    ) -> None:

        key = channel(
            project_id,
            execution_state_id,
        )

        room = self._rooms.get(key)

        # ایجاد Listener فقط برای اولین کاربر
        if room is None:

            room = _Room(
                asyncio.get_running_loop().create_future()
            )

            self._rooms[key] = room

            room.task = asyncio.create_task(
                self._listen(key, room)
            )

            self._tasks.add(room.task)

            room.task.add_done_callback(
                self._tasks.discard
            )

        # ثبت اتصال کاربر
        room.sockets.add(ws)

        try:

            # انتظار برای آماده شدن اشتراک Redis
            await asyncio.shield(room.ready)

        except BaseException:

            await self.disconnect(
                project_id,
                execution_state_id,
                ws,
            )

            raise

    # حذف اتصال کاربر
    async def disconnect(
        self,
        project_id: int,
        execution_state_id: int,
        ws: WebSocket,
    ) -> None:

        key = channel(
            project_id,
            execution_state_id,
        )

        room = self._rooms.get(key)

        if room is None:
            return

        room.sockets.discard(ws)

        # توقف Listener بعد از خروج آخرین کاربر
        if not room.sockets:

            self._rooms.pop(key)

            room.task.cancel()

            await asyncio.gather(
                room.task,
                return_exceptions=True,
            )

    # ارسال پیام به یک کاربر
    async def _send(
        self,
        ws: WebSocket,
        payload: dict,
        resolved: bool,
    ) -> bool:

        try:

            await asyncio.wait_for(
                ws.send_json(payload),
                timeout=2,
            )

        except Exception:

            logger.warning(
                "Mediation socket send failed",
                exc_info=True,
            )

            await _close(ws, 1011)

            return False

        # بستن اتصال بعد از حل تعارض
        if resolved:

            await _close(ws, 1000)

        return True

    # دریافت پیام‌های Redis و ارسال به کاربران
    async def _listen(
        self,
        key: str,
        room: _Room,
    ) -> None:

        try:

            async with self.redis.pubsub() as sub:

                # عضویت در کانال اختصاصی داوری
                async with asyncio.timeout(5):

                    await sub.subscribe(key)

                    ack = await sub.get_message(
                        timeout=None,
                    )

                    if not ack or ack["type"] != "subscribe":

                        raise ConnectionError(
                            "Redis subscription failed"
                        )

                # اعلام آماده بودن Listener
                room.ready.set_result(None)

                # دریافت مداوم پیام‌های Redis
                async for message in sub.listen():

                    if message["type"] != "message":
                        continue

                    try:

                        event = MediationEvent.model_validate_json(
                            message["data"]
                        )

                    except ValidationError:

                        continue

                    # جلوگیری از تداخل پیام پروژه‌ها
                    if channel(
                        event.project_id,
                        event.execution_state_id,
                    ) != key:

                        continue

                    resolved = (
                        event.type == "CONFLICT_RESOLVED"
                    )

                    payload = event.model_dump(
                        mode="json",
                        exclude_none=True,
                    )

                    clients = tuple(room.sockets)

                    # حذف Room داوری پایان‌یافته
                    if resolved and self._rooms.get(key) is room:

                        self._rooms.pop(key, None)

                    # ارسال هم‌زمان پیام به تمام کاربران
                    delivered = await asyncio.gather(
                        *(
                            self._send(
                                ws,
                                payload,
                                resolved,
                            )
                            for ws in clients
                        )
                    )

                    # حذف اتصال‌های قطع‌شده یا پایان‌یافته
                    for ws, ok in zip(
                        clients,
                        delivered,
                    ):

                        if resolved or not ok:

                            room.sockets.discard(ws)

                    if not room.sockets:
                        return

        except Exception as exc:

            logger.exception(
                "Mediation listener failed for %s",
                key,
            )

            if not room.ready.done():

                room.ready.set_exception(exc)

        finally:

            # پاک‌سازی منابع Listener
            if self._rooms.get(key) is room:

                self._rooms.pop(key)

            if not room.ready.done():

                room.ready.cancel()

            remaining = tuple(room.sockets)

            room.sockets.clear()

            await asyncio.gather(
                *(
                    _close(ws, 1012)
                    for ws in remaining
                )
            )

    # پاک‌سازی منابع هنگام توقف برنامه
    async def aclose(self) -> None:

        tasks = tuple(self._tasks)

        rooms = list(self._rooms.values())

        self._rooms.clear()

        for room in rooms:

            if not room.ready.done():

                room.ready.cancel()

        # توقف تمام Listenerها
        for task in tasks:

            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        # بستن اتصال‌های باقی‌مانده
        await asyncio.gather(
            *(
                _close(ws, 1012)
                for room in rooms
                for ws in room.sockets
            )
        )