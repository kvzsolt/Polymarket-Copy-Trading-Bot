"""Fetch the logs that were mined while the stream was down."""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

from pmcopy.utils.logger import get_logger, redact_error_detail

logger = get_logger("MissedLogs")

RpcCall = Callable[[str, list[Any]], Awaitable[Any]]

# Polygon mines a block every 1.5 seconds; a smaller number asks for a few too many.
_BLOCK_SECONDS = 1.4
# The most that Alchemy's free plan answers in one query.
_BLOCKS_PER_QUERY = 10
# About half an hour. Older sells are reported instead of copied at a very different price.
_MAX_BLOCKS = 1200
# The free plan allows about eight of these queries per second.
_PAUSE_SECONDS = 0.12
_TRIES = 3


async def missed_logs(
    rpc: RpcCall,
    filters: Sequence[Mapping[str, Any]],
    seconds: float,
    *,
    pause_seconds: float = _PAUSE_SECONDS,
) -> list[dict[str, Any]]:
    """Return the logs of the last ``seconds`` that match any filter, oldest first."""

    head = int(str(await rpc("eth_blockNumber", [])), 16)
    wanted = math.ceil(seconds / _BLOCK_SECONDS)
    blocks = min(wanted, _MAX_BLOCKS)
    if blocks < wanted:
        logger.error(
            "leader_trades_missed | offline_minutes=%d checked_minutes=%d - compare the positions "
            "of your leaders with your own",
            seconds / 60,
            blocks * _BLOCK_SECONDS / 60,
        )
    found: dict[tuple[int, int], dict[str, Any]] = {}
    for start in range(max(0, head - blocks + 1), head + 1, _BLOCKS_PER_QUERY):
        end = min(start + _BLOCKS_PER_QUERY - 1, head)
        for log_filter in filters:
            query = {**log_filter, "fromBlock": hex(start), "toBlock": hex(end)}
            for log in await _get_logs(rpc, query, pause_seconds):
                position = (int(str(log["blockNumber"]), 16), int(str(log["logIndex"]), 16))
                found[position] = log
            await asyncio.sleep(pause_seconds)
    return [found[position] for position in sorted(found)]


async def _get_logs(
    rpc: RpcCall, query: Mapping[str, Any], pause_seconds: float
) -> list[dict[str, Any]]:
    """Ask once more when the provider refuses, which it does when calls come too fast."""

    for remaining in reversed(range(_TRIES)):
        try:
            logs = await rpc("eth_getLogs", [dict(query)])
            return [log for log in logs or () if isinstance(log, dict)]
        except RuntimeError as exc:
            if not remaining:
                raise
            logger.info("missed_logs_query_repeated | error=%s", redact_error_detail(exc))
            await asyncio.sleep(pause_seconds * 10)
    return []


__all__ = ["RpcCall", "missed_logs"]
