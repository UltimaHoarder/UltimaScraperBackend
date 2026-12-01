"""Results that redis-py types as either awaitable or immediate."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable


async def resolved[T](value: Awaitable[T] | T) -> T:
    """``value``, awaited when it is awaitable.

    redis-py declares each command as returning ``Awaitable[T] | T`` because
    one signature serves its sync and asyncio clients. The asyncio client
    always returns the awaitable; this keeps the result's type ``T``.
    """
    if inspect.isawaitable(value):
        return await value
    return value
