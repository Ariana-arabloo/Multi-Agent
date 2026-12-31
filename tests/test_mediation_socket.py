import asyncio
import os

from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio

from redis.asyncio import Redis

from app.mediation_socket import (
    MediationConnectionManager,
    MediationEvent,
    channel,
)


pytestmark = pytest.mark.asyncio


# ایجاد دو Worker مستقل برای تست Redis Pub/Sub
@pytest_asyncio.fixture
async def workers():

    url = os.getenv("TEST_REDIS_URL")

    if not url:

        pytest.skip(
            "Set TEST_REDIS_URL to run Redis integration tests"
        )

    async with (
        Redis.from_url(url) as first,
        Redis.from_url(url) as second,
    ):

        a = MediationConnectionManager(first)

        b = MediationConnectionManager(second)

        # شناسه تصادفی برای جلوگیری از تداخل تست‌ها
        project_id = (
            uuid4().int % 2_000_000_000
        ) + 1

        try:

            yield a, b, project_id

        finally:

            # پاک‌سازی منابع بعد از هر تست
            await asyncio.gather(
                a.aclose(),
                b.aclose(),
            )


# ساخت پیام آزمایشی داوری
def event(
    pid: int,
    resolved: bool = False,
):

    if resolved:

        return MediationEvent(
            type="CONFLICT_RESOLVED",
            project_id=pid,
            execution_state_id=1,
            decision_type="accept_risk",
            decided_by=42,
        )

    return MediationEvent(
        type="MEDIATION_ALERT",
        project_id=pid,
        execution_state_id=1,
    )


# انتظار تا برقراری شرط موردنظر
async def until(check):

    async with asyncio.timeout(4):

        while not check():

            await asyncio.sleep(0.01)


# انتظار برای تعداد مشخص Subscriberهای Redis
async def wait_subscribers(
    redis,
    key,
    expected,
):

    async with asyncio.timeout(4):

        while (
            await redis.pubsub_numsub(key)
        )[0][1] != expected:

            await asyncio.sleep(0.01)


# تست ۱ - انتشار پیام بین دو Worker و بستن اتصال‌ها
async def test_two_workers_and_graceful_close(
    workers,
):

    a, b, pid = workers

    x = AsyncMock()
    y = AsyncMock()

    # اتصال دو کاربر به دو Worker مستقل
    await a.connect(pid, 1, x)

    await b.connect(pid, 1, y)

    # بررسی فعال بودن هر دو Listener
    await wait_subscribers(
        a.redis,
        channel(pid, 1),
        2,
    )

    # انتشار هشدار داوری
    await a.publish(
        event(pid)
    )

    # انتشار پیام حل تعارض
    await b.publish(
        event(pid, True)
    )

    # انتظار برای بسته شدن هر دو اتصال
    await until(
        lambda: (
            x.close.await_count
            and y.close.await_count
        )
    )

    # بررسی پیام‌های دریافتی هر دو کاربر
    for ws in (x, y):

        received = [
            call.args[0]
            for call in ws.send_json.await_args_list
        ]

        assert received == [

            event(pid).model_dump(
                exclude_none=True
            ),

            event(pid, True).model_dump(),

        ]

        # بررسی بسته شدن استاندارد اتصال
        ws.close.assert_awaited_once_with(
            code=1000
        )

    # بررسی پاک‌سازی Roomها
    assert not a._rooms

    assert not b._rooms


# تست ۲ - جداسازی پروژه‌ها و پیام‌های نامعتبر
async def test_isolation_and_invalid_message(
    workers,
):

    a, b, pid = workers

    x = AsyncMock()
    y = AsyncMock()
    z = AsyncMock()

    # اتصال به پروژه اصلی
    await a.connect(pid, 1, x)

    # اتصال به پروژه متفاوت
    await a.connect(pid + 1, 1, y)

    # اتصال به فریز متفاوت همان پروژه
    await a.connect(pid, 2, z)

    # انتشار پیام نامعتبر
    await b.redis.publish(
        channel(pid, 1),
        "invalid",
    )

    # انتشار پیام پروژه اشتباه در کانال اصلی
    await b.redis.publish(
        channel(pid, 1),
        event(pid + 1, True).model_dump_json(),
    )

    # انتشار پیام معتبر
    await b.publish(
        event(pid, True)
    )

    await until(
        lambda: x.close.await_count
    )

    # بررسی دریافت پیام معتبر توسط کاربر اصلی
    x.send_json.assert_awaited_once_with(
        event(pid, True).model_dump()
    )

    # سایر کاربران نباید پیام دریافت کنند
    for ws in (y, z):

        ws.send_json.assert_not_awaited()

        ws.close.assert_not_awaited()


# تست ۳ - اشتراک مشترک Redis و پاک‌سازی منابع
async def test_shared_subscription_and_cleanup(
    workers,
):

    a, b, pid = workers

    x = AsyncMock()
    y = AsyncMock()

    # اتصال هم‌زمان دو کاربر به یک Worker
    await asyncio.gather(
        a.connect(pid, 1, x),
        a.connect(pid, 1, y),
    )

    key = channel(pid, 1)

    # بررسی تعداد Subscriberهای Redis
    subscribers = await b.redis.pubsub_numsub(
        key
    )

    # دو کاربر باید فقط یک Listener داشته باشند
    assert subscribers[0][1] == 1

    # قطع اتصال کاربر اول
    await a.disconnect(pid, 1, x)

    # انتشار پیام برای کاربر باقی‌مانده
    await b.publish(
        event(pid)
    )

    await until(
        lambda: y.send_json.await_count
    )

    # کاربر قطع‌شده نباید پیام دریافت کند
    x.send_json.assert_not_awaited()

    # قطع اتصال آخرین کاربر
    await a.disconnect(pid, 1, y)

    # بررسی قطع اتصال تکراری
    await a.disconnect(pid, 1, y)

    # بررسی حذف Room
    assert not a._rooms

    # بررسی آزاد شدن اشتراک Redis
    await wait_subscribers(
        b.redis,
        key,
        0,
    )


# تست ۴ - مدیریت اتصال خراب بدون اختلال در سایر کاربران
async def test_broken_socket(
    workers,
):

    a, b, pid = workers

    x = AsyncMock()
    y = AsyncMock()

    # شبیه‌سازی خرابی اتصال کاربر اول
    x.send_json.side_effect = OSError()

    # اتصال هر دو کاربر
    await a.connect(pid, 1, x)

    await a.connect(pid, 1, y)

    # انتشار هشدار داوری
    await b.publish(
        event(pid)
    )

    # انتشار پیام پایان داوری
    await b.publish(
        event(pid, True)
    )

    await until(
        lambda: y.close.await_count
    )

    # اتصال خراب فقط یک بار تلاش به ارسال دارد
    assert x.send_json.await_count == 1

    # کاربر سالم هر دو پیام را دریافت می‌کند
    assert y.send_json.await_count == 2

    # بررسی بسته شدن اتصال خراب
    x.close.assert_awaited_once_with(
        code=1011
    )

    # بررسی بسته شدن عادی اتصال سالم
    y.close.assert_awaited_once_with(
        code=1000
    )


# تست ۵ - پاک‌سازی منابع هنگام توقف برنامه
async def test_shutdown(
    workers,
):

    a, b, pid = workers

    x = AsyncMock()

    # ایجاد اتصال فعال
    await a.connect(pid, 1, x)

    # بررسی وجود Listener فعال
    tasks = tuple(a._tasks)

    assert len(tasks) == 1

    # شبیه‌سازی توقف Manager
    await a.aclose()

    # بررسی متوقف شدن Listener
    assert tasks[0].done()

    # بررسی آزاد شدن اشتراک Redis
    await wait_subscribers(
        b.redis,
        channel(pid, 1),
        0,
    )

    # بررسی بسته شدن اتصال
    x.close.assert_awaited_once_with(
        code=1012
    )

    # بررسی پاک‌سازی Roomها
    assert not a._rooms