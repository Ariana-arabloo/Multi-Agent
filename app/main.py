import asyncio
import json
import logging
import os

from functools import lru_cache

from fastapi import (
    FastAPI,
    HTTPException,
    Request,
    Response,
    status,
)

from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from sse_starlette.sse import EventSourceResponse

from temporalio.client import Client

from app.events import event_manager

from app.schemas import (
    ProjectCreate,
    ConflictSummaryResponse,
)

from schemas import ConflictSummarySchema

from pydantic import ValidationError

from app.core.conflict_summarizer import (
    fallback_summary,
)

from app.repositories.projects import WAITING_FOR_HUMAN

from app.mediation_api import (
    mediation_lifespan,
    router as mediation_router,
)

from app.mediation_ws import router as mediation_ws_router

from workflows import AgenticWorkflow


logger = logging.getLogger(__name__)


app = FastAPI(
    lifespan=mediation_lifespan,
    title="Multi-Agent System API",
    description="Core asynchronous communication API",
    version="1.0.0",
)


# اتصال مسیر داوری انسانی
app.include_router(mediation_router)


# اتصال مسیر WebSocket داوری انسانی
app.include_router(mediation_ws_router)


# تنظیمات ارتباط فرانت‌اند و بک‌اند
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


# دریافت Connection Pool موجود
def get_pool(request: Request):

    pool = getattr(
        request.app.state,
        "mediation_pool",
        None,
    )

    if pool is None:

        raise HTTPException(
            status_code=503,
            detail="Database connection is unavailable",
        )

    return pool


# دریافت تنظیمات صف Temporal
@lru_cache(maxsize=1)
def get_task_queue():

    return os.getenv(
        "TEMPORAL_TASK_QUEUE",
        "agent-freeze-queue",
    )


# استفاده مجدد از اتصال Temporal
async def get_temporal_client(request: Request):

    state = request.app.state

    client = getattr(state, "workflow_client", None)

    if client is not None:
        return client

    if not hasattr(state, "workflow_client_lock"):

        state.workflow_client_lock = asyncio.Lock()

    async with state.workflow_client_lock:

        client = getattr(state, "workflow_client", None)

        if client is None:

            client = await asyncio.wait_for(
                Client.connect(
                    os.getenv(
                        "TEMPORAL_ADDRESS",
                        "127.0.0.1:7233",
                    )
                ),
                timeout=10,
            )

            state.workflow_client = client

        return client


# مدیریت خطاهای غیرمنتظره
@app.exception_handler(Exception)
async def global_exception_handler(
    request: Request,
    exc: Exception,
):

    logger.exception(
        "Unexpected server error",
        exc_info=exc,
    )

    return JSONResponse(
        status_code=500,
        content={
            "error": "Internal Server Error",
            "message": "خطای پیش‌بینی نشده‌ای رخ داده است.",
        },
    )


# بررسی سلامت سرور
@app.get("/")
def read_root():

    return {
        "message": "Hello from FastAPI and Docker!"
    }


# ساخت پروژه و شروع Workflow واقعی
@app.post(
    "/api/v1/projects",
    status_code=status.HTTP_201_CREATED,
)
async def create_project(
    project: ProjectCreate,
    request: Request,
):

    pool = get_pool(request)

    # بررسی در دسترس بودن Temporal
    try:

        client = await get_temporal_client(request)

    except Exception as exc:

        logger.exception("Temporal connection failed")

        raise HTTPException(
            status_code=503,
            detail="Temporal service is unavailable",
        ) from exc

    # ثبت پروژه در PostgreSQL
    project_id = await pool.fetchval(
        """
        INSERT INTO projects (
            name,
            status,
            created_at
        )
        VALUES (
            $1,
            'Starting',
            CURRENT_TIMESTAMP
        )
        RETURNING id
        """,
        project.name,
    )

    workflow_id = f"project-{project_id}"

    try:

        # اجرای Workflow روی صف Worker
        await client.start_workflow(
            AgenticWorkflow.run,
            args=[
                project_id,
                project.name,
            ],
            id=workflow_id,
            task_queue=get_task_queue(),
        )

    except Exception as exc:

        logger.exception(
            "Failed to confirm workflow start for project %s",
            project_id,
        )

        raise HTTPException(
            status_code=503,
            detail={
                "message": "Workflow start could not be confirmed",
                "project_id": project_id,
            },
        ) from exc

    # جلوگیری از بازنویسی وضعیت در صورت فریز سریع
    await pool.execute(
        """
        UPDATE projects
        SET status = 'Running'
        WHERE id = $1
          AND status = 'Starting'
        """,
        project_id,
    )

    return {
        "message": "Project creation accepted",
        "project_id": project_id,
        "workflow_id": workflow_id,
        "status": "processing",
    }


# دریافت وضعیت فعلی پروژه و آخرین تعارض ذخیره‌شده
@app.get("/api/v1/projects/{project_id}/status")
async def get_project_status(
    project_id: int,
    request: Request,
    response: Response,
):

    pool = get_pool(request)

    # جلوگیری از دریافت وضعیت قدیمی از Cache
    response.headers["Cache-Control"] = "no-store"

    # دریافت پروژه و آخرین Snapshot با یک Query
    row = await pool.fetchrow(
        """
        SELECT
            p.id AS project_id,
            p.status,
            p.paused_at,

            snapshot.id AS execution_state_id,

            snapshot.state_data ->> 'source_node'
                AS source_node,

            snapshot.state_data ->> 'target_node'
                AS target_node,

            snapshot.state_data ->> 'stop_reason'
                AS reason

        FROM projects p

        LEFT JOIN LATERAL (
            SELECT
                s.id,
                s.state_data
            FROM execution_states s
            WHERE s.project_id = p.id
              AND s.workflow_run_id IS NOT NULL
              AND p.status = $2
            ORDER BY s.id DESC
            LIMIT 1
        ) AS snapshot ON TRUE

        WHERE p.id = $1
        """,
        project_id,
        WAITING_FOR_HUMAN,
    )

    # بررسی وجود پروژه
    if row is None:

        raise HTTPException(
            status_code=404,
            detail="Project not found",
        )

    conflict = None

    # بازیابی اطلاعات تعارض فعال
    if (
        row["status"] == WAITING_FOR_HUMAN
        and row["execution_state_id"] is not None
        and row["source_node"]
        and row["target_node"]
    ):

        conflict = {
            "execution_state_id": row["execution_state_id"],

            "source_node": row["source_node"],

            "target_node": row["target_node"],

            "reason": (
                row["reason"]
                or "logical_deadlock"
            ),

            "timestamp": (
                row["paused_at"].isoformat()
                if row["paused_at"]
                else None
            ),
        }

    return {
        "project_id": row["project_id"],
        "status": row["status"],
        "conflict": conflict,
    }


# دریافت خلاصه تعارض فعال پروژه
@app.get(
    "/api/v1/projects/{project_id}/conflict-summary",
    response_model=ConflictSummaryResponse,
    tags=["Mediation"],
    summary="Get active conflict summary",
    responses={
        202: {
            "model": ConflictSummaryResponse,
            "description": "Conflict summary is being prepared",
        },
        404: {
            "description": "No active conflict found",
        },
        503: {
            "description": "Database connection is unavailable",
        },
    },
)
async def get_conflict_summary(
    project_id: int,
    request: Request,
    response: Response,
    include_logs: bool = False,
):

    # استفاده از Connection Pool موجود
    pool = get_pool(request)

    # جلوگیری از نمایش اطلاعات قدیمی در مرورگر
    response.headers["Cache-Control"] = "no-store"

    # دریافت آخرین Snapshot پروژه با یک Query
    row = await pool.fetchrow(
        """
        SELECT
            p.id AS project_id,
            p.paused_at,

            snapshot.id AS execution_state_id,

            snapshot.state_data ->> 'source_node'
                AS source_node,

            snapshot.state_data ->> 'target_node'
                AS target_node,

            snapshot.state_data ->> 'stop_reason'
                AS stop_reason,

            snapshot.state_data ->> 'iteration_count'
                AS iteration_count,

            snapshot.state_data ->> 'conflict_summary'
                AS conflict_summary

        FROM projects p

        JOIN LATERAL (
            SELECT
                s.id,
                s.state_data
            FROM execution_states s
            WHERE s.project_id = p.id
              AND s.workflow_run_id IS NOT NULL
            ORDER BY s.id DESC
            LIMIT 1
        ) AS snapshot ON TRUE

        WHERE p.id = $1
          AND p.status = $2
          AND p.paused_at IS NOT NULL
          AND snapshot.state_data ->> 'status' = $2
        """,
        project_id,
        WAITING_FOR_HUMAN,
    )

    # بررسی وجود تعارض فعال
    if (
        row is None
        or not (row["source_node"] or "").strip()
        or not (row["target_node"] or "").strip()
    ):

        raise HTTPException(
            status_code=404,
            detail="No active conflict found",
            headers={"Cache-Control": "no-store"},
        )

    # آماده‌سازی اطلاعات خلاصه برای نمایش اختیاری
    logs = []

    if include_logs:

        iteration_count = row["iteration_count"]

        if iteration_count and iteration_count.isdigit():

            logs.append(
                f"تعداد چرخه‌های بررسی: {iteration_count}"
            )

        if (
            row["stop_reason"]
            == "logical_deadlock_max_iterations"
        ):

            logs.append(
                "فرایند به دلیل رسیدن به حداکثر تعداد تلاش متوقف شده است."
            )

    # دریافت خلاصه کش‌شده
    cached_summary = row["conflict_summary"]

    # فریز انجام شده ولی خلاصه هنوز آماده نیست
    if cached_summary is None:

        response.status_code = status.HTTP_202_ACCEPTED

        response.headers["Retry-After"] = "2"

        summary = None

        summary_status = "pending"

    else:

        # اعتبارسنجی خلاصه ذخیره‌شده
        try:

            summary = ConflictSummarySchema.model_validate_json(
                cached_summary
            )

        except ValidationError:

            logger.warning(
                "Invalid cached conflict summary for snapshot %s",
                row["execution_state_id"],
            )

            summary = fallback_summary()

        summary_status = "ready"

    # ساخت پاسخ استاندارد API
    return ConflictSummaryResponse(
        project_id=row["project_id"],
        execution_state_id=row["execution_state_id"],
        source_node=row["source_node"],
        target_node=row["target_node"],
        paused_at=row["paused_at"],
        summary_status=summary_status,
        conflict_summary=summary,
        logs=logs,
    )


# استریم رویدادهای پروژه
@app.get("/api/v1/projects/{project_id}/stream")
async def stream_project_events(project_id: str):

    async def event_generator():

        queue = event_manager.subscribe(project_id)

        try:

            # اعلام اتصال موفق به فرانت‌اند
            yield {
                "data": json.dumps({
                    "type": "CONNECTED",
                    "project_id": project_id,
                    "status": "connected",
                })
            }

            # انتظار برای دریافت رویدادهای جدید
            while True:

                event = await queue.get()

                yield {
                    "data": json.dumps(
                        event,
                        ensure_ascii=False,
                    )
                }

        finally:

            # آزادسازی اتصال کاربر
            event_manager.unsubscribe(
                project_id,
                queue,
            )

    return EventSourceResponse(
        event_generator(),
        ping=15,
    )