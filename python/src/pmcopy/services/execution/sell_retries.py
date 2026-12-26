"""Repeat a copied sell that did not go through.

A missed buy costs an opportunity. A missed sell leaves the follower alone in a position that its
leader has left, so it is worth another try.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence

from pmcopy.utils.logger import get_logger

logger = get_logger("SellRetries")

RETRY_DELAYS_SECONDS = (3.0, 10.0, 30.0, 60.0, 120.0, 300.0)


class SellRetries:
    """Run the repeated attempts in the background."""

    def __init__(self, delays: Sequence[float] = RETRY_DELAYS_SECONDS) -> None:
        self._delays = tuple(delays)
        self._tasks: dict[str, asyncio.Task[None]] = {}

    def schedule(self, key: str, attempt: Callable[[], Awaitable[bool]]) -> None:
        """Call ``attempt`` after growing pauses until it returns True.

        ``key`` names the sell; while it is being repeated, scheduling it again changes nothing.
        """

        if key in self._tasks:
            return
        task = asyncio.create_task(self._run(key, attempt), name=f"sell-retry-{key}")
        self._tasks[key] = task
        task.add_done_callback(lambda _done: self._tasks.pop(key, None))

    async def close(self) -> None:
        """Stop every pending attempt."""

        tasks = tuple(self._tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _run(self, key: str, attempt: Callable[[], Awaitable[bool]]) -> None:
        for number, delay in enumerate(self._delays, start=2):
            await asyncio.sleep(delay)
            try:
                finished = await attempt()
            except Exception as exc:
                logger.warning("copied_sell_retry_failed | sell=%s error=%r", key, exc)
                continue
            if finished:
                logger.info("copied_sell_retry_done | sell=%s attempt=%d", key, number)
                return
        logger.error(
            "copied_sell_given_up | sell=%s attempts=%d - the leader sold and this account still "
            "holds the position",
            key,
            len(self._delays) + 1,
        )


__all__ = ["RETRY_DELAYS_SECONDS", "SellRetries"]
