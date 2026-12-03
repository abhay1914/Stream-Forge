
import asyncio
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware

from backend.app.api import routes as api_routes
from backend.app.api.routes import router
from backend.app.engine.prometheus_metrics import (
    record_worker_batch,
    render_prometheus_metrics,
    sync_queue_gauges,
)
from backend.app.engine.worker import EventWorker
from backend.app.storage.repository import EventRepository


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PROCESSING_INTERVAL_SECONDS = float(
    os.getenv("PROCESSING_INTERVAL_SECONDS", "5")
)

DEFAULT_CORS_ORIGINS = [
    "http://localhost:3000",
    "http://127.0.0.1:3000",
    "http://localhost:5173",
    "http://127.0.0.1:5173",
]


def _get_cors_origins() -> list[str]:
    raw_origins = os.getenv("CORS_ORIGINS", "")
    if not raw_origins.strip():
        return DEFAULT_CORS_ORIGINS
    return [origin.strip() for origin in raw_origins.split(",") if origin.strip()]


async def background_worker():
    repository = EventRepository()
    worker = EventWorker(repository=repository)

    while True:
        try:
            result = await asyncio.to_thread(
                worker.process_pending_events,
                limit=100,
            )

            if result["found"] > 0:
                record_worker_batch(result)
                logger.info("Background worker result: %s", result)

            sync_queue_gauges(repository.get_event_status_counts())

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Background worker encountered an error")

        await asyncio.sleep(PROCESSING_INTERVAL_SECONDS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    worker_task = asyncio.create_task(background_worker())
    logger.info("Background worker started")

    try:
        yield
    finally:
        worker_task.cancel()

        try:
            await worker_task
        except asyncio.CancelledError:
            pass

        logger.info("Background worker stopped")


app = FastAPI(
    title="StreamForge API",
    description="Temperature event processing API",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=_get_cors_origins(),
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "Accept"],
)

app.include_router(router)


@app.get("/")
def root():
    return {
        "message": "StreamForge API is running",
        "docs": "/docs",
    }


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.get("/metrics")
def prometheus_metrics():
    """Expose Prometheus time-series metrics for scraping."""
    sync_queue_gauges(api_routes.repository.get_event_status_counts())
    payload, content_type = render_prometheus_metrics()
    return Response(content=payload, media_type=content_type)
