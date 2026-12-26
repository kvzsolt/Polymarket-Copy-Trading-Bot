"""Fetch strategy-profiling history from the public Polymarket v2 Data API.

Walk activity, trades, and closed positions with the API's cursor. Bound the
activity by the configured lookback and each walk by the existing page budget.
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Any

import aiohttp

from pmcopy.integrations.polymarket.history_client import (
    HistoryPage,
    PolymarketHistoryClient,
    parse_history_page,
)

_DATA_API_BASE = "https://data-api.polymarket.com/v2"
_CLOSED_POSITION_ALIASES = (
    ("closed_at", "closedAt"),
    ("realized_pnl", "realizedPnl"),
    ("avg_price", "avgPrice"),
    ("entry_size", "entrySize"),
    ("total_size", "entrySize"),
    ("totalBought", "entrySize"),
    ("exit_avg_price", "exitAvgPrice"),
    ("exit_price", "exitPrice"),
    ("current_price", "curPrice"),
)


@dataclass(frozen=True)
class LoadedHistory:
    """In-memory normalized history for one leader wallet."""

    wallet: str
    activity: list[dict[str, Any]] = field(default_factory=list)
    trades: list[dict[str, Any]] = field(default_factory=list)
    closed_positions: list[dict[str, Any]] = field(default_factory=list)
    lookback_days: int = 30


class LeaderHistoryLoader:
    """Fetches a leader's recent activity / trades / closed positions."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 20.0,
        max_offset: int = 3000,
        page_limit: int = 500,
        lookback_days: int = 30,
    ) -> None:
        self._timeout_seconds = timeout_seconds
        self._max_offset = max(0, max_offset)
        self._page_limit = max(1, page_limit)
        self._lookback_days = max(1, lookback_days)
        self._activity_client = PolymarketHistoryClient(timeout_seconds=timeout_seconds)

    async def load(self, wallet: str) -> LoadedHistory:
        wallet = (wallet or "").strip()
        if not wallet:
            return LoadedHistory(wallet="")
        wallet_lower = wallet.lower()

        now_ms = int(time.time() * 1000)
        start_ms = now_ms - self._lookback_days * 86_400_000

        activity = await self._fetch_all_pages(partial(
            self._activity_client.fetch_activity_page,
            wallet=wallet_lower, start_ts=start_ms, limit=self._page_limit,
        ))
        params = {"user": wallet_lower, "limit": str(self._page_limit)}
        trades = await self._fetch_all_pages(partial(self._fetch_json_page, "/trades", params))
        closed = await self._fetch_all_pages(partial(
            self._fetch_json_page, "/positions", {**params, "status": "CLOSED"},
        ))

        return LoadedHistory(
            wallet=wallet_lower,
            activity=activity,
            trades=trades,
            closed_positions=[self._normalize_closed_position(row) for row in closed],
            lookback_days=self._lookback_days,
        )

    @staticmethod
    def _normalize_closed_position(row: dict[str, Any]) -> dict[str, Any]:
        normalized = dict(row)
        for source, target in _CLOSED_POSITION_ALIASES:
            if normalized.get(target) is None and row.get(source) is not None:
                normalized[target] = row[source]
        return normalized

    async def _fetch_all_pages(
        self,
        fetcher: Callable[..., Awaitable[HistoryPage]],
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(1 + self._max_offset // self._page_limit):
            page = await fetcher(cursor=cursor)
            rows.extend(page.rows)
            cursor = page.next_cursor
            if cursor is None or cursor in seen_cursors:
                break
            seen_cursors.add(cursor)
        return rows

    async def _fetch_json_page(
        self, path: str, params: dict[str, str], *, cursor: str | None = None,
    ) -> HistoryPage:
        wire_params = {**params, "cursor": cursor} if cursor is not None else params
        url = f"{_DATA_API_BASE}{path}"
        timeout = aiohttp.ClientTimeout(total=self._timeout_seconds)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(url, params=wire_params) as resp:
                    if resp.status >= 400:
                        return HistoryPage(rows=[])
                    payload = await resp.json()
        except (aiohttp.ClientError, TimeoutError):
            return HistoryPage(rows=[])

        return parse_history_page(payload, "data", "trades", "positions", "results")
