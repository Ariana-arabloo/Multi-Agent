import asyncio
import json

from collections import defaultdict
from datetime import datetime, timezone

import asyncpg


# کانال انتشار رویدادهای پروژه
CHANNEL = "project_events"


# انتشار رویداد در PostgreSQL
async def publish_event(
    conn: asyncpg.Connection,
    event_type: str,
    project_id: int,
    execution_state_id: int,
    status: str,
    **details,
) -> None:

    payload = {
        "type": event_type,
        "project_id": project_id,
        "execution_state_id": execution_state_id,
        "status": status,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **details,
    }

    await conn.execute(
        "SELECT pg_notify($1, $2)",
        CHANNEL,
        json.dumps(payload, ensure_ascii=False),
    )


# مدیریت اتصال کاربران به SSE
class EventManager:

    def __init__(self):
        self.subscribers = defaultdict(set)

    # ثبت اتصال جدید
    def subscribe(self, project_id: str) -> asyncio.Queue:

        queue = asyncio.Queue(maxsize=100)

        self.subscribers[project_id].add(queue)

        return queue

    # حذف اتصال کاربر
    def unsubscribe(
        self,
        project_id: str,
        queue: asyncio.Queue,
    ) -> None:

        queues = self.subscribers.get(project_id)

        if queues is None:
            return

        queues.discard(queue)

        if not queues:
            self.subscribers.pop(project_id, None)

    # دریافت رویداد از PostgreSQL
    def on_notification(
        self,
        connection,
        pid,
        channel,
        payload,
    ) -> None:

        event = json.loads(payload)

        project_id = str(event["project_id"])

        for queue in self.subscribers.get(project_id, ()):

            if queue.full():
                queue.get_nowait()

            queue.put_nowait(event)


# نمونه مشترک مدیریت رویدادها
event_manager = EventManager()