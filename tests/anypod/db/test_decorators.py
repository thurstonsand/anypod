# pyright: reportPrivateUsage=false

"""Tests for running a database operation to completion under cancellation."""

import asyncio
from collections.abc import Coroutine, Generator
import gc
from typing import Any

import anyio
import pytest

from anypod.db.decorators import _run_to_completion


class _CountedSteps(Coroutine[Any, Any, None]):
    """A coroutine that counts how many times its task resumes it."""

    def __init__(self, coroutine: Coroutine[Any, Any, None]) -> None:
        self._coroutine = coroutine
        self.steps = 0

    def send(self, value: Any) -> Any:
        self.steps += 1
        return self._coroutine.send(value)

    def throw(self, *args: Any) -> Any:
        self.steps += 1
        return self._coroutine.throw(*args)

    def close(self) -> None:
        self._coroutine.close()

    def __await__(self) -> Generator[Any]:
        return self._coroutine.__await__()


@pytest.mark.asyncio
async def test_a_caller_in_a_cancelled_anyio_scope_waits_without_spinning() -> None:
    """An already cancelled AnyIO scope does not wake the caller over and over."""
    released = asyncio.Event()
    asyncio.get_running_loop().call_later(0.05, released.set)
    finished: list[bool] = []

    async def operation() -> None:
        await released.wait()
        finished.append(True)

    async def caller() -> None:
        with anyio.CancelScope() as scope:
            scope.cancel()
            await _run_to_completion(operation())

    counted = _CountedSteps(caller())
    await asyncio.get_running_loop().create_task(counted)

    assert finished == [True]
    assert counted.steps < 10


@pytest.mark.asyncio
async def test_an_operation_failing_as_its_caller_is_cancelled_is_retrieved() -> None:
    """The failure becomes the cancellation's cause and is never left unretrieved."""
    loop = asyncio.get_running_loop()
    unhandled: list[dict[str, Any]] = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _, context: unhandled.append(context))

    async def operation() -> None:
        raise ValueError("the write failed")

    caller = asyncio.ensure_future(_run_to_completion(operation()))
    await asyncio.sleep(0)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError) as cancelled:
        await caller
    del caller
    gc.collect()
    loop.set_exception_handler(previous_handler)

    assert isinstance(cancelled.value.__cause__, ValueError)
    assert unhandled == []
