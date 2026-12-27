import uuid
import asyncio
import json

from sse_starlette.sse import EventSourceResponse

from fastapi import (
    FastAPI,
    status,
    Request,
)

from fastapi.responses import JSONResponse

from fastapi.middleware.cors import CORSMiddleware

from app.schemas import ProjectCreate

from app.mediation_api import (
    mediation_lifespan,
    router as mediation_router,
)


app = FastAPI(
    lifespan=mediation_lifespan,
    title="Multi-Agent System API",
    description="Core asynchronous communication API",
    version="1.0.0",
)


# اتصال مسیر داوری انسانی
app.include_router(mediation_router)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# مدیریت خطاهای عمومی
@app.exception_handler(Exception)
async def global_exception_handler(
    request: Request,
    exc: Exception,
):

    return JSONResponse(
        status_code=500,
        content={
            "error": "Internal Server Error",
            "message": "خطای پیش‌بینی نشده‌ای رخ داده است.",
        },
    )


@app.get("/")
def read_root():

    return {
        "message": "Hello from FastAPI and Docker!"
    }


# مسیر قبلی ساخت پروژه
@app.post(
    "/api/v1/projects",
    status_code=status.HTTP_201_CREATED,
)
async def create_project(project: ProjectCreate):

    project_id = str(uuid.uuid4())

    return {
        "message": "Project creation accepted",
        "project_id": project_id,
        "status": "processing",
    }


# مسیر قبلی استریم رویدادها
@app.get("/api/v1/projects/{project_id}/stream")
async def stream_project_events(project_id: str):

    async def event_generator():

        yield {
            "data": json.dumps(
                {
                    "node_id": "system",
                    "status": "connected",
                }
            )
        }

        await asyncio.sleep(2)

        yield {
            "data": json.dumps(
                {
                    "node_id": "3",
                    "status": "processing",
                }
            )
        }

        await asyncio.sleep(3)

        yield {
            "data": json.dumps(
                {
                    "node_id": "3",
                    "status": "success",
                }
            )
        }

        while True:

            await asyncio.sleep(15)

            yield {
                "data": json.dumps(
                    {
                        "node_id": "system",
                        "status": "ping",
                    }
                )
            }

    return EventSourceResponse(event_generator())