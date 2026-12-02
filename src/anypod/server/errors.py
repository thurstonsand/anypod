"""HTTP responses for the admin API's refusals, invalid arguments and failures.

Every admin error response is ``{"error": "<sentence>"}``, where the sentence
says what failed and, where there is one, the request that would succeed.
Refusals carry their sentence from the operations layer; invalid arguments
are described by ``anypod.validation_sentences``; any other error is
reported as an internal failure.
"""

import logging

from fastapi import FastAPI, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel
from starlette.responses import Response

from ..exceptions import (
    AnypodError,
    InvalidArgumentsError,
    OperationRefusedError,
    UnknownClipError,
    UnknownDownloadError,
    UnknownFeedError,
    UnknownRevisionError,
    UnknownRunError,
    describe_error,
)
from ..validation_sentences import describe_invalid_arguments

logger = logging.getLogger(__name__)

ADMIN_PREFIX = "/admin"

UNEXPECTED_FAILURE = "anypod failed unexpectedly; its log has the details."


def _error_response(status_code: int, sentence: str) -> JSONResponse:
    """Build an admin error response."""
    return JSONResponse(status_code=status_code, content={"error": sentence})


def _body_parameters(request: Request) -> list[str]:
    """Return the body parameters the matched route accepts, in declared order."""
    route = request.scope.get("route")
    if not isinstance(route, APIRoute):
        return []
    for param in route.dependant.body_params:
        annotation = param.field_info.annotation
        for candidate in (annotation, *getattr(annotation, "__args__", ())):
            if isinstance(candidate, type) and issubclass(candidate, BaseModel):
                return list(candidate.model_fields)
    return []


async def _invalid_request(request: Request, exc: Exception) -> Response:
    """Describe a request FastAPI refused at validation in Anypod's words."""
    assert isinstance(exc, RequestValidationError)
    if not request.url.path.startswith(ADMIN_PREFIX):
        return await request_validation_exception_handler(request, exc)
    sentence = describe_invalid_arguments(exc.errors(), _body_parameters(request))
    logger.warning(
        "Admin request refused at validation.",
        extra={"path": request.url.path, "error": sentence},
    )
    return _error_response(422, sentence)


async def _anypod_error(request: Request, exc: Exception) -> Response:
    """Turn an Anypod exception raised by an admin operation into a response."""
    assert isinstance(exc, AnypodError)
    match exc:
        case InvalidArgumentsError():
            status_code = 422
        case (
            UnknownFeedError()
            | UnknownDownloadError()
            | UnknownRunError()
            | UnknownRevisionError()
            | UnknownClipError()
        ):
            status_code = 404
        case OperationRefusedError():
            status_code = 409
        case _:
            logger.error(
                "Admin operation failed.",
                extra={"path": request.url.path},
                exc_info=exc,
            )
            return _error_response(500, f"anypod failed: {describe_error(exc)}")
    logger.info(
        "Admin request refused.",
        extra={"path": request.url.path, "status_code": status_code},
    )
    return _error_response(status_code, str(exc))


async def _unexpected_error(request: Request, exc: Exception) -> Response:
    """Report an error that is not an Anypod exception without leaking its text."""
    if not request.url.path.startswith(ADMIN_PREFIX):
        return PlainTextResponse("Internal Server Error", status_code=500)
    logger.error(
        "Admin operation failed unexpectedly.",
        extra={"path": request.url.path},
        exc_info=exc,
    )
    return _error_response(500, UNEXPECTED_FAILURE)


def register_admin_error_handlers(app: FastAPI) -> None:
    """Register the handlers that turn admin errors into ``{"error": ...}`` responses.

    Args:
        app: The app serving the admin router.
    """
    app.add_exception_handler(RequestValidationError, _invalid_request)
    app.add_exception_handler(AnypodError, _anypod_error)
    app.add_exception_handler(Exception, _unexpected_error)
