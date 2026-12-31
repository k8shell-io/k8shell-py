from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from contextlib import suppress
from typing import Any, TypeVar

T = TypeVar("T")


async def sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def cleanup(func: Callable[[], Coroutine[Any, Any, object]]) -> None:
    """Runs func to its end, also when the current task is cancelled meanwhile."""
    task = asyncio.ensure_future(func())
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


async def do_or_undo(
    func: Callable[[], Coroutine[Any, Any, T]],
    undo: Callable[[T], Coroutine[Any, Any, object]],
) -> T:
    """Runs func to its end; when the current task is cancelled meanwhile, undoes it."""
    task = asyncio.ensure_future(func())
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        with suppress(Exception):
            await undo(await task)
        raise
