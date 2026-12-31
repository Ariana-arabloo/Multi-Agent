import asyncio
import json
import logging
import os

from contextlib import asynccontextmanager, suppress

from redis.asyncio import Redis

from app.mediation_socket import MediationConnectionManager
from app.events import event_manager, CHANNEL

import asyncpg

from fastapi import (
    APIRouter,
    FastAPI,
    Header,
    HTTPException,
    Request,
)

from temporalio.client import Client

from app.repositories.projects import WAITING_FOR_HUMAN

from app.schemas import (
    MediationRequest,
    MediationResponse,
)

from mediation import normalize_decision
from workflows import AgenticWorkflow


logger = logging.getLogger(__name__)


router = APIRouter(
    prefix="/api/v1/projects",
    tags=["Mediation"],
)


# ثبت تصمیم انسان در دیتابیس
async def record_decision(
    pool,
    project_id,
    decision,
    expected_id,
):

    async with pool.acquire() as conn:

        async with conn.transaction():

            # بررسی وجود پروژه و جلوگیری از درخواست هم‌زمان
            project = await conn.fetchrow(
                """
                SELECT status
                FROM projects
                WHERE id = $1
                FOR UPDATE
                """,
                project_id,
            )

            if project is None:

                raise HTTPException(
                    status_code=404,
                    detail="Project not found",
                )

            # بررسی وضعیت پروژه
            if project["status"] != WAITING_FOR_HUMAN:

                raise HTTPException(
                    status_code=409,
                    detail="Project is not waiting for mediation",
                )

            # دریافت آخرین Snapshot پروژه
            snapshot = await conn.fetchrow(
                """
                SELECT
                    id,
                    workflow_id,
                    workflow_run_id,
                    freeze_seq,
                    state_data->>'status' AS phase
                FROM execution_states
                WHERE project_id = $1
                  AND workflow_run_id IS NOT NULL
                ORDER BY id DESC
                LIMIT 1
                """,
                project_id,
            )

            # بررسی معتبر بودن اطلاعات Workflow
            if (
                snapshot is None
                or not snapshot["workflow_id"]
                or not snapshot["workflow_run_id"]
                or (snapshot["freeze_seq"] or 0) < 1
                or snapshot["phase"] != WAITING_FOR_HUMAN
            ):

                raise HTTPException(
                    status_code=409,
                    detail="No routable freeze for this project",
                )

            # جلوگیری از ثبت تصمیم مربوط به فریز قبلی
            if (
                expected_id is not None
                and expected_id != snapshot["id"]
            ):

                raise HTTPException(
                    status_code=409,
                    detail="This freeze is out of date",
                )

            # ثبت تصمیم انسان
            intervention_id = await conn.fetchval(
                """
                INSERT INTO human_interventions (
                    project_id,
                    execution_state_id,
                    decision,
                    status,
                    created_at,
                    next_attempt_at
                )
                VALUES (
                    $1,
                    $2,
                    $3::jsonb,
                    'pending',
                    NOW() AT TIME ZONE 'UTC',
                    NOW()
                )
                ON CONFLICT (execution_state_id)
                DO NOTHING
                RETURNING id
                """,
                project_id,
                snapshot["id"],
                json.dumps(
                    decision,
                    ensure_ascii=False,
                ),
            )

            if intervention_id is None:

                raise HTTPException(
                    status_code=409,
                    detail="This freeze already has a decision",
                )

            return MediationResponse(
                project_id=project_id,
                execution_state_id=snapshot["id"],
                intervention_id=intervention_id,
            )


# مسیر دریافت تصمیم کاربر
@router.post(
    "/{project_id}/mediate",
    status_code=202,
    response_model=MediationResponse,
)
async def mediate(
    project_id: int,
    body: MediationRequest,
    request: Request,
    x_execution_state_id: int | None = Header(
        default=None,
        gt=0,
    ),
):

    if not 0 < project_id <= 2147483647:

        raise HTTPException(
            status_code=404,
            detail="Project not found",
        )

    # اعتبارسنجی تصمیم با منطق ساب‌تسک دوم
    try:

        decision = normalize_decision(
            body.model_dump(
                mode="json",
                exclude_none=True,
            )
        )

    except ValueError as exc:

        raise HTTPException(
            status_code=422,
            detail="Invalid mediation decision or agent",
        ) from exc

    state = request.app.state

    if getattr(state, "mediation_pool", None) is None:

        raise HTTPException(
            status_code=503,
            detail="Mediation database is not configured",
        )

    # ثبت پایدار تصمیم
    result = await record_decision(
        state.mediation_pool,
        project_id,
        decision,
        x_execution_state_id,
    )

    # اطلاع به پردازش پس‌زمینه برای ارسال Signal
    state.mediation_wake.set()

    return result


# ارسال یک تصمیم ثبت‌شده به Temporal
async def deliver_one(pool, client):

    # رزرو یک تصمیم برای ارسال
    row = await pool.fetchrow(
        """
        WITH candidate AS (
            SELECT id
            FROM human_interventions
            WHERE status = 'pending'
              AND execution_state_id IS NOT NULL
              AND next_attempt_at <= NOW()
            ORDER BY next_attempt_at, id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )

        UPDATE human_interventions AS h

        SET
            attempts = h.attempts + 1,
            next_attempt_at = NOW() + INTERVAL '30 seconds'

        FROM candidate AS c,
             execution_states AS s

        WHERE h.id = c.id
          AND s.id = h.execution_state_id
          AND s.project_id = h.project_id

        RETURNING
            h.id,
            h.decision,
            h.attempts,
            s.workflow_id,
            s.workflow_run_id,
            s.freeze_seq
        """
    )

    if row is None:
        return False

    try:

        # دریافت Workflow مربوط به همان اجرای پروژه
        handle = client.get_workflow_handle(
            row["workflow_id"],
            run_id=row["workflow_run_id"],
        )

        decision = json.loads(
            row["decision"]
        )

        # ارسال Signal ساب‌تسک دوم
        await asyncio.wait_for(
            handle.signal(
                AgenticWorkflow.submit_mediation,
                args=[
                    row["freeze_seq"],
                    decision,
                ],
            ),
            timeout=5,
        )

    except Exception:

        logger.exception(
            "Signal delivery failed for intervention %s",
            row["id"],
        )

    else:

        # ثبت موفقیت ارسال Signal
        await pool.execute(
            """
            UPDATE human_interventions
            SET
                status = 'sent',
                next_attempt_at = NULL
            WHERE id = $1
              AND status = 'pending'
              AND attempts = $2
            """,
            row["id"],
            row["attempts"],
        )

    return True


# مدیریت ارسال تصمیم‌ها در پس‌زمینه
async def dispatch(pool, wake):

    client = None

    while True:

        wake.clear()

        try:

            if client is None:

                client = await asyncio.wait_for(
                    Client.connect(
                        os.getenv(
                            "TEMPORAL_ADDRESS",
                            "127.0.0.1:7233",
                        )
                    ),
                    timeout=5,
                )

            if await deliver_one(pool, client):
                continue

        except Exception:

            logger.exception(
                "Mediation dispatcher unavailable"
            )

            client = None

        try:

            await asyncio.wait_for(
                wake.wait(),
                timeout=3,
            )

        except TimeoutError:

            pass


# مدیریت چرخه عمر Redis و WebSocket داوری
@asynccontextmanager
async def mediation_lifespan(app: FastAPI):

    redis_url = os.getenv(
        "REDIS_URL",
        "redis://127.0.0.1:6379/0",
    )

    # ایجاد Redis Client
    async with Redis.from_url(redis_url) as redis:

        # ایجاد مدیر اتصال‌های WebSocket داوری
        manager = MediationConnectionManager(
            redis
        )

        # دسترسی به Manager در مسیرهای FastAPI
        app.state.mediation_manager = manager

        try:

            # اجرای Lifespan قبلی دیتابیس و SSE
            async with _database_lifespan(app):

                yield

        finally:

            # پاک‌سازی اتصال‌ها و Listenerهای Redis
            await manager.aclose()


# مدیریت اتصال دیتابیس و پردازش پس‌زمینه
@asynccontextmanager
async def _database_lifespan(app: FastAPI):

    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        yield
        return

    # ایجاد Pool دیتابیس
    async with asyncpg.create_pool(
        database_url,
        min_size=1,
        max_size=5,
    ) as pool:

        app.state.mediation_pool = pool
        app.state.mediation_wake = asyncio.Event()

        # اتصال اختصاصی برای دریافت رویدادهای PostgreSQL
        listener = await asyncpg.connect(database_url)

        try:

            await listener.add_listener(
                CHANNEL,
                event_manager.on_notification,
            )

            logger.info("SSE Listener started")

            # اجرای پردازش پس‌زمینه داوری
            task = asyncio.create_task(
                dispatch(
                    pool,
                    app.state.mediation_wake,
                )
            )

            try:

                # فعال نگه داشتن اتصال‌ها در طول اجرای برنامه
                yield

            finally:

                # توقف پردازش پس‌زمینه
                task.cancel()

                with suppress(asyncio.CancelledError):
                    await task

        finally:

            # بستن اتصال Listener هنگام توقف برنامه
            await listener.close()

            app.state.mediation_pool = None

            logger.info("SSE Listener stopped")