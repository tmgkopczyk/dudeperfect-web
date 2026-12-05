import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.exception_handlers import (
    request_validation_exception_handler,
)
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.templating import Jinja2Templates


logger = logging.getLogger(__name__)


def register_error_handlers(
    app: FastAPI,
    templates: Jinja2Templates,
):

    def is_api_request(request: Request) -> bool:
        path = request.url.path
        return path == "/api" or path.startswith("/api/")

    def render_error(
        request: Request,
        template: str,
        status_code: int,
        context: dict | None = None,
        headers: dict | None = None,
    ):
        return templates.TemplateResponse(
            template,
            {
                "request": request,
                **(context or {}),
            },
            status_code=status_code,
            headers=headers,
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_error_handler(
        request: Request,
        exc: StarletteHTTPException,
    ):
        if is_api_request(request):
            return JSONResponse(
                status_code=exc.status_code,
                content={"detail": exc.detail},
                headers=exc.headers,
            )

        if exc.status_code == 404:
            template = "errors/404.html"
        else:
            template = "errors/error.html"

        return render_error(
            request,
            template,
            exc.status_code,
            {
                "status_code": exc.status_code,
                "message": "We couldn't complete your request.",
            },
            headers=exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request,
        exc: RequestValidationError,
    ):
        if is_api_request(request):
            return await request_validation_exception_handler(
                request,
                exc,
            )

        return render_error(
            request,
            "errors/error.html",
            422,
            {
                "status_code": 422,
                "message": "The information provided could not be processed.",
            },
        )

    @app.exception_handler(Exception)
    async def internal_error_handler(
        request: Request,
        exc: Exception,
    ):
        logger.error(
            "Unhandled application exception",
            exc_info=(type(exc), exc, exc.__traceback__),
        )

        if is_api_request(request):
            return JSONResponse(
                status_code=500,
                content={"detail": "Internal Server Error"},
            )

        return render_error(
            request,
            "errors/500.html",
            500,
        )