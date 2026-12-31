import asyncio
import json
import logging
import os

from contextlib import asynccontextmanager, suppress

import asyncpg

from redis.asyncio import Redis

from fastapi import (
    APIRouter,
    FastAPI,
    Header,
    HTTPException,
    Request,
)

from temporalio.client import Client

from app.events import event_manager, CHANNEL

from app.mediation_socket import (
    MediationConnectionManager,
    MediationEvent,
)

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


# دریافت شناسه کاربر از اطلاعات احراز هویت
def actor_id(request: Request) -> str | None:

    value = getattr(
        request.state,
        "user_id",
        None,
    )

    if value is None:
        return None

    return str(value)


# ثبت تصمیم انسان در دیتابیس
async def record_decision(
    pool,
    project_id,
    decision,
    expected_id,
    decided_by=None,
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

            # ثبت تصمیم و شناسه تصمیم‌گیرنده
            intervention_id = await conn.fetchval(
                """
                INSERT INTO human_interventions (
                    project_id,
                    execution_state_id,
                    decision,
                    decided_by,
                    status,
                    created_at,
                    next_attempt_at
                )
                VALUES (
                    $1,
                    $2,
                    $3::jsonb,
                    $4,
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
                decided_by,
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

    # اعتبارسنجی تصمیم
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

    # ثبت پایدار تصمیم انسان
    result = await record_decision(
        state.mediation_pool,
        project_id,
        decision,
        x_execution_state_id,
        actor_id(request),
    )

    # اطلاع به پردازش پس‌زمینه
    state.mediation_wake.set()

    return result


# انتشار پیام پایان داوری
async def publish_resolved(
    manager,
    row,
    decision,
):

    try:

        async with asyncio.timeout(2):

            await manager.publish(
                MediationEvent(
                    type="CONFLICT_RESOLVED",
                    project_id=row["project_id"],
                    execution_state_id=row["execution_state_id"],
                    decision_type=decision["action"],
                    decided_by=row["decided_by"],
                )
            )

    except Exception:

        # خطای Redis نباید باعث ارسال مجدد Signal شود
        logger.exception(
            "Signal sent but Redis publish failed for intervention %s",
            row["id"],
        )


# ارسال یک تصمیم ثبت‌شده به Temporal
async def deliver_one(
    pool,
    client,
    manager=None,
):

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
            h.project_id,
            h.execution_state_id,
            h.decision,
            h.decided_by,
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

        # ارسال Signal به Temporal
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
        updated_id = await pool.fetchval(
            """
            UPDATE human_interventions

            SET
                status = 'sent',
                next_attempt_at = NULL

            WHERE id = $1
              AND status = 'pending'
              AND attempts = $2

            RETURNING id
            """,
            row["id"],
            row["attempts"],
        )

        # انتشار پیام فقط بعد از ارسال موفق Signal
        if updated_id is not None and manager is not None:

            await publish_resolved(
                manager,
                row,
                decision,
            )

    return True


# مدیریت ارسال تصمیم‌ها در پس‌زمینه
async def dispatch(
    pool,
    wake,
    manager,
):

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

            if await deliver_one(
                pool,
                client,
                manager,
            ):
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

    async with Redis.from_url(redis_url) as redis:

        manager = MediationConnectionManager(
            redis
        )

        app.state.mediation_manager = manager

        try:

            async with _database_lifespan(app):

                yield

        finally:

            await manager.aclose()


# مدیریت اتصال دیتابیس و پردازش پس‌زمینه
@asynccontextmanager
async def _database_lifespan(app: FastAPI):

    database_url = os.getenv("DATABASE_URL")

    if not database_url:

        yield

        return

    async with asyncpg.create_pool(
        database_url,
        min_size=1,
        max_size=5,
    ) as pool:

        app.state.mediation_pool = pool

        app.state.mediation_wake = asyncio.Event()

        # اتصال اختصاصی دریافت رویدادهای SSE
        listener = await asyncpg.connect(database_url)

        try:

            await listener.add_listener(
                CHANNEL,
                event_manager.on_notification,
            )

            logger.info("SSE Listener started")

            # اجرای Dispatcher با ConnectionManager موجود
            task = asyncio.create_task(
                dispatch(
                    pool,
                    app.state.mediation_wake,
                    app.state.mediation_manager,
                )
            )

            try:

                yield

            finally:

                task.cancel()

                with suppress(asyncio.CancelledError):

                    await task

        finally:

            await listener.close()

            app.state.mediation_pool = None

            logger.info("SSE Listener stopped")