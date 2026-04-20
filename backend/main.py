"""
FastAPI application — Entry point for the Agentic AI System.
Provides REST API, file upload, and SSE streaming endpoints.
"""

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, File, UploadFile, Form
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from backend.config import Config
from backend.messaging.message_types import TaskRequest, StreamEvent
from backend.messaging.redis_queue import message_queue
from backend.orchestrator.task_orchestrator import orchestrator
from backend.document_parser import extract_text, get_supported_formats

# ── Logging Setup ──────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)-30s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


# ── Lifespan ───────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown lifecycle."""
    # Startup
    logger.info("=" * 60)
    logger.info("  Agentic AI System — Starting Up")
    logger.info("=" * 60)

    # Validate config
    issues = Config.validate()
    if issues:
        for issue in issues:
            logger.warning(f"Config issue: {issue}")

    # Connect to Redis
    try:
        await message_queue.connect()
        logger.info("Redis connection established")
    except Exception as e:
        logger.error(f"Redis connection failed: {e}")
        logger.warning("System will operate without Redis message persistence")

    yield

    # Shutdown
    logger.info("Shutting down...")
    await message_queue.disconnect()
    logger.info("Shutdown complete")


# ── FastAPI App ────────────────────────────────────────────────────────────
app = FastAPI(
    title="Agentic AI System",
    description="Multi-agent system for complex task decomposition and execution",
    version="1.0.0",
    lifespan=lifespan,
)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Serve frontend static files
app.mount("/static", StaticFiles(directory="frontend"), name="static")


# ── Request/Response Models ────────────────────────────────────────────────
class TaskSubmitRequest(BaseModel):
    """Request body for submitting a task."""
    task: str = Field(..., min_length=10, max_length=5000, description="The complex task to process")


class HealthResponse(BaseModel):
    """Health check response."""
    status: str
    redis_connected: bool
    uptime_seconds: float
    active_tasks: int


# Track startup time
_startup_time = time.time()


# ── API Endpoints ──────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def serve_frontend():
    """Serve the frontend HTML."""
    try:
        with open("frontend/index.html", "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    except FileNotFoundError:
        return HTMLResponse(content="<h1>Frontend not found</h1>", status_code=404)


@app.get("/health", response_model=HealthResponse)
async def health_check():
    """System health check endpoint."""
    redis_ok = False
    try:
        if message_queue._connected:
            await message_queue._redis.ping()
            redis_ok = True
    except Exception:
        pass

    return HealthResponse(
        status="healthy" if redis_ok else "degraded",
        redis_connected=redis_ok,
        uptime_seconds=round(time.time() - _startup_time, 2),
        active_tasks=len(orchestrator.get_active_tasks()),
    )


@app.post("/api/task")
async def submit_task(request: TaskSubmitRequest):
    """
    Submit a complex task for processing.
    Returns an SSE stream with real-time updates.
    """
    logger.info(f"Received task: {request.task[:100]}...")

    task_request = TaskRequest(user_input=request.task)

    async def event_stream():
        """Generate SSE events from the orchestrator."""
        try:
            async for event in orchestrator.process_task(task_request):
                yield event.to_sse()
                await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            logger.info(f"Client disconnected for task {task_request.task_id}")
        except Exception as e:
            logger.error(f"Stream error: {e}")
            error_event = StreamEvent(
                event_type="error",
                task_id=task_request.task_id,
                data=str(e),
            )
            yield error_event.to_sse()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
            "X-Task-ID": task_request.task_id,
        },
    )


@app.post("/api/task/upload")
async def submit_task_with_document(
    task: str = Form(...),
    file: UploadFile = File(...),
):
    """
    Submit a task with a document upload.
    Extracts text from the document and includes it as context.
    """
    logger.info(f"Received task with file: {file.filename} ({file.content_type})")

    # Read and parse the file
    try:
        content = await file.read()
        if len(content) > 10 * 1024 * 1024:  # 10 MB limit
            raise HTTPException(status_code=413, detail="File too large (max 10MB)")

        doc_text = extract_text(file.filename, content)
        logger.info(f"Extracted {len(doc_text)} chars from {file.filename}")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f"File processing error: {e}")
        raise HTTPException(status_code=400, detail=f"Cannot process file: {e}")

    # Combine user task with document context
    combined_task = (
        f"{task}\n\n"
        f"--- UPLOADED DOCUMENT: {file.filename} ---\n"
        f"{doc_text}"
    )

    task_request = TaskRequest(user_input=combined_task)

    async def event_stream():
        try:
            async for event in orchestrator.process_task(task_request):
                yield event.to_sse()
                await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            logger.info(f"Client disconnected for task {task_request.task_id}")
        except Exception as e:
            logger.error(f"Stream error: {e}")
            error_event = StreamEvent(
                event_type="error",
                task_id=task_request.task_id,
                data=str(e),
            )
            yield error_event.to_sse()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
            "X-Task-ID": task_request.task_id,
        },
    )


@app.get("/api/formats")
async def get_formats():
    """Get supported file formats."""
    return JSONResponse(content={"formats": get_supported_formats()})


@app.get("/api/tasks/active")
async def get_active_tasks():
    """Get currently active tasks."""
    return JSONResponse(content=orchestrator.get_active_tasks())


@app.get("/api/task/{task_id}/status")
async def get_task_status(task_id: str):
    """Get the status of a specific task from Redis."""
    state = await message_queue.get_task_state(task_id)
    if not state:
        raise HTTPException(status_code=404, detail="Task not found")
    return JSONResponse(content=state)


@app.get("/api/system/stats")
async def get_system_stats():
    """Get system-wide statistics."""
    redis_ok = False
    try:
        if message_queue._connected:
            await message_queue._redis.ping()
            redis_ok = True
    except Exception:
        pass

    return JSONResponse(content={
        "uptime_seconds": round(time.time() - _startup_time, 2),
        "redis_connected": redis_ok,
        "active_tasks": orchestrator.get_active_tasks(),
        "retry_stats": orchestrator.retry_manager.get_stats(),
        "batch_stats": orchestrator.batch_manager.get_stats(),
    })


# ── Entry Point ────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "backend.main:app",
        host=Config.HOST,
        port=Config.PORT,
        reload=True,
        log_level="info",
    )
