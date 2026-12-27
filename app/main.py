import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.database import close_db, init_db
from app.errors import APIError, error_response
from app.redis_client import close_redis, init_redis
from app.routes import eval as eval_routes
from app.routes import orders as orders_routes
from app.routes import payments as payments_routes
from app.routes import riders as riders_routes
from app.routes import support as support_routes
from app.routes import tracking as tracking_routes
from app.workers.dispatcher import (
    dispatch_consumer_loop,
    offer_expiry_sweeper_loop,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("tomato_live")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting Tomato Live backend...")
    settings = get_settings()
    await init_db()
    await init_redis()

    dispatcher_tasks = [
        asyncio.create_task(dispatch_consumer_loop(worker_id=i))
        for i in range(settings.DISPATCH_WORKERS)
    ]
    sweeper_task = asyncio.create_task(offer_expiry_sweeper_loop())
    bg_tasks = [*dispatcher_tasks, sweeper_task]
    try:
        yield
    finally:
        logger.info("Shutting down Tomato Live backend...")
        for task in bg_tasks:
            task.cancel()
        await asyncio.gather(*bg_tasks, return_exceptions=True)
        await close_redis()
        await close_db()


app = FastAPI(
    title="Tomato Live",
    description="Production-grade food delivery order dispatch and live tracking backend",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(APIError)
async def api_error_handler(_: Request, exc: APIError):
    return error_response(
        exc.status_code, exc.code, exc.message, exc.details, headers=exc.headers
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(_: Request, exc: RequestValidationError):
    return error_response(
        422,
        "VALIDATION_ERROR",
        "Request validation failed",
        exc.errors(),
    )


@app.exception_handler(HTTPException)
async def http_exception_handler(_: Request, exc: HTTPException):
    code_map = {
        400: "BAD_REQUEST",
        401: "UNAUTHORIZED",
        403: "FORBIDDEN",
        404: "NOT_FOUND",
        409: "CONFLICT",
    }
    code = code_map.get(exc.status_code, f"HTTP_{exc.status_code}")
    return error_response(exc.status_code, code, str(exc.detail))


@app.exception_handler(Exception)
async def unhandled_exception_handler(_: Request, exc: Exception):
    logger.exception("Unhandled exception: %s", exc)
    return error_response(500, "INTERNAL_SERVER_ERROR", "An unexpected error occurred")


@app.get("/health", tags=["health"])
async def health_check():
    return {"status": "ok", "service": "tomato-live"}


app.include_router(eval_routes.router)
app.include_router(orders_routes.router)
app.include_router(payments_routes.router)
app.include_router(riders_routes.router)
app.include_router(tracking_routes.router)
app.include_router(support_routes.router)
