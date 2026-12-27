"""First equity of each account on each UTC day, the base of the daily loss limit."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timezone
from decimal import Decimal

import asyncpg


class DayEquityRepo:
    """Keep the day's first equity in PostgreSQL, so a restart does not forget a loss."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        today: Callable[[], date] = lambda: datetime.now(timezone.utc).date(),
    ) -> None:
        self._pool = pool
        self._today = today
        self._known: dict[str, tuple[date, Decimal]] = {}

    async def day_start(self, user_id: str, equity: Decimal) -> Decimal:
        """Return today's first equity; ``equity`` becomes it when there is none yet."""

        day = self._today()
        known = self._known.get(user_id)
        if known is not None and known[0] == day:
            return known[1]
        async with self._pool.acquire() as conn:
            first = await conn.fetchval(
                """
                INSERT INTO account_day_equity (user_id, day, equity)
                VALUES ($1, $2, $3)
                ON CONFLICT (user_id, day) DO UPDATE SET equity = account_day_equity.equity
                RETURNING equity
                """,
                user_id,
                day,
                equity,
            )
        value = Decimal(str(first))
        self._known[user_id] = (day, value)
        return value


__all__ = ["DayEquityRepo"]
