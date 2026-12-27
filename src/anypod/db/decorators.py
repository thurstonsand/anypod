"""Database operation decorators for consistent error handling."""

import asyncio
from collections.abc import Awaitable, Callable
import contextlib
from functools import wraps
import inspect
from typing import Any, cast

import anyio
from sqlalchemy.exc import SQLAlchemyError

from ..exceptions import DatabaseOperationError


async def _run_to_completion[T](operation: Awaitable[T]) -> T:
    """Run a database operation to its end even if the calling task is cancelled.

    A cancellation that lands inside a transaction makes SQLAlchemy discard
    the connection without rolling it back, and SQLite's write lock stays
    with it, so every other writer waits out the busy timeout and fails. The
    operation runs in a task of its own instead, and a cancellation received
    meanwhile is raised once it has finished.

    Args:
        operation: The database operation.

    Returns:
        The operation's result.

    Raises:
        asyncio.CancelledError: If the caller was cancelled while it ran,
            chained to the error the operation raised, if any.
    """
    task = asyncio.ensure_future(operation)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as cancelled:
        # The shielded scope stops an AnyIO scope that is already cancelled
        # from cancelling each wait again; a plain task.cancel() still lands
        # once per call, so the loop ends.
        with anyio.CancelScope(shield=True):
            while not task.done():
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait({task})
        raise cancelled from None if task.cancelled() else task.exception()


def _extract_value_from_path(
    bound_args: inspect.BoundArguments, path: str
) -> str | None:
    """Extract a value from bound arguments at runtime by following a dotted path.

    Args:
        bound_args: The bound arguments from the decorated function call.
        path: The dotted attribute path to extract (e.g., "feed.id").

    Returns:
        The extracted string value.
    """
    base_param_name, *attr_path = path.split(".")
    current_value: Any = bound_args.arguments[base_param_name]
    for attr in attr_path:
        current_value = getattr(current_value, attr)
    return cast(str | None, current_value)


def _base_db_error_handler[**P, T](
    operation: str,
    id_paths: dict[str, str] | None = None,
) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]:
    """A generalized, internal decorator for handling database errors.

    It extracts multiple IDs based on a dictionary of paths and
    injects them into the raised DatabaseOperationError.

    Args:
        operation: Description of the operation for error messages.
        id_paths: A dictionary mapping the desired keyword in the final error
                  (e.g., "feed_id") to its extraction path (e.g., "feed.id").

    Returns:
        A decorator that wraps a function in SQLAlchemyError handling.
    """
    if id_paths is None:
        id_paths = {}

    def decorator(func: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
        sig = inspect.signature(func)

        @wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            # --- Extraction and Error Handling at runtime ---
            extracted_ids: dict[str, str | None] = {}
            if id_paths:
                bound_args = sig.bind(*args, **kwargs)
                bound_args.apply_defaults()
                for id_name, path in id_paths.items():
                    extracted_ids[id_name] = _extract_value_from_path(bound_args, path)

            try:
                return await _run_to_completion(func(*args, **kwargs))
            except SQLAlchemyError as e:
                raise DatabaseOperationError(
                    f"Failed to {operation}", **extracted_ids
                ) from e

        return wrapper

    return decorator


def handle_db_errors[**P, T](
    operation: str,
) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]:
    """Decorator for generic database operations without specific context.

    Catches SQLAlchemyError and raises DatabaseOperationError.
    """
    return _base_db_error_handler(operation=operation)


def handle_feed_db_errors[**P, T](
    operation: str,
    feed_id_from: str = "feed_id",
) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]:
    """Decorator for database operations involving a feed.

    Extracts feed_id for error reporting and raises DatabaseOperationError.
    """
    id_paths = {"feed_id": feed_id_from}
    return _base_db_error_handler(operation=operation, id_paths=id_paths)


def handle_download_db_errors[**P, T](
    operation: str,
    feed_id_from: str = "feed_id",
    download_id_from: str = "download_id",
) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]:
    """Decorator for database operations involving a feed and download.

    Extracts feed_id and download_id for error reporting and raises DatabaseOperationError.
    """
    id_paths = {
        "feed_id": feed_id_from,
        "download_id": download_id_from,
    }
    return _base_db_error_handler(operation=operation, id_paths=id_paths)
