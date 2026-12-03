"""FastAPI application factory with centralized exception handling and lifecycle management."""

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from datanexus import __platform_edition__, __version__
from datanexus.api.routes import (
    benchmarks,
    health,
    ingestion,
    lakehouse,
    lineage,
    pipelines,
    processing,
    quality,
    recovery,
    streaming,
)
from datanexus.core.config import get_settings
from datanexus.core.exceptions import DataNexusError
from datanexus.core.logging import configure_logging, get_logger
from datanexus.db.migrations import run_migrations
from datanexus.orchestration.pipelines import sync_pipeline_definitions

logger = get_logger("api.app")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    settings = get_settings()
    configure_logging(settings.datanexus_log_level)
    settings.ensure_directories()
    run_migrations()
    sync_pipeline_definitions()
    logger.info(
        "datanexus_api_started", version=__version__, env=settings.datanexus_env
    )
    yield
    logger.info("datanexus_api_stopping")


def create_app() -> FastAPI:
    """Create and configure the DATANEXUS FastAPI application."""
    app = FastAPI(
        title="DATANEXUS Platform API",
        description=(
            "Autonomous Data Engineering, Pipeline Orchestration & Distributed Processing Platform"
        ),
        version=__version__,
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://127.0.0.1:8501", "http://localhost:8501"],
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "DELETE"],
        allow_headers=["*"],
    )

    @app.exception_handler(DataNexusError)
    async def datanexus_error_handler(
        _request: Request, exc: DataNexusError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                    "details": exc.details,
                }
            },
        )

    @app.exception_handler(Exception)
    async def unhandled_error_handler(
        _request: Request, exc: Exception
    ) -> JSONResponse:
        logger.error("unhandled_api_error", error=str(exc))
        return JSONResponse(
            status_code=500,
            content={
                "error": {
                    "code": "INTERNAL_SERVER_ERROR",
                    "message": "An unexpected internal error occurred.",
                    "details": {"type": type(exc).__name__},
                }
            },
        )

    @app.get("/", tags=["root"])
    async def root() -> dict[str, str]:
        return {
            "platform": "DATANEXUS",
            "version": __version__,
            "edition": __platform_edition__,
            "docs_url": "/docs",
        }

    @app.get("/health", tags=["root"])
    async def root_health() -> dict[str, object]:
        return await health.get_health()

    prefix = "/api/v1"
    app.include_router(health.router, prefix=prefix)
    app.include_router(pipelines.router, prefix=prefix)
    app.include_router(ingestion.router, prefix=prefix)
    app.include_router(lakehouse.router, prefix=prefix)
    app.include_router(processing.router, prefix=prefix)
    app.include_router(streaming.router, prefix=prefix)
    app.include_router(quality.router, prefix=prefix)
    app.include_router(lineage.router, prefix=prefix)
    app.include_router(recovery.router, prefix=prefix)
    app.include_router(benchmarks.router, prefix=prefix)

    return app


app = create_app()
