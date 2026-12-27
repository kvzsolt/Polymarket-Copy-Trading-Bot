"""The stored parts of the account limits against a real PostgreSQL."""

from __future__ import annotations

import time
from datetime import date
from decimal import Decimal

import pytest

from pmcopy.domain.order_lifecycle import IntentSide
from pmcopy.storage.postgres.day_equity_repo import DayEquityRepo
from pmcopy.storage.postgres.fills_repo import FillsRepo
from pmcopy.storage.postgres.reservations_repo import ReservationsRepo
from tests.test_reservation_service import _pg_pool, create_mock_intent

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_day_start_equity_survives_a_restart() -> None:
    async with _pg_pool() as pool:
        day = [date(2026, 12, 26)]
        assert await DayEquityRepo(pool, today=lambda: day[0]).day_start(
            "u1", Decimal("350.25")
        ) == Decimal("350.25")

        restarted = DayEquityRepo(pool, today=lambda: day[0])
        assert await restarted.day_start("u1", Decimal(300)) == Decimal("350.25")
        assert await restarted.day_start("u2", Decimal(80)) == Decimal(80)
        day[0] = date(2026, 12, 27)
        assert await restarted.day_start("u1", Decimal(300)) == Decimal(300)


async def test_spending_and_open_buys_are_read_per_account() -> None:
    async with _pg_pool() as pool:
        async with pool.acquire() as conn:
            for user, side, age in (
                ("u1", "BUY", 60),
                ("u1", "SELL", 60),
                ("u1", "BUY", 90_000),
                ("u2", "BUY", 60),
            ):
                await conn.execute(
                    """
                    INSERT INTO fills (user_id, order_id, condition_id, side, size_tokens, price,
                                       fill_ts, created_at)
                    VALUES ($1, $2, 'c', $3, '10', '0.4', 1, to_timestamp($4))
                    """,
                    user,
                    f"{user}-{side}-{age}",
                    side,
                    time.time() - age,
                )
        spending = await FillsRepo(pool).buy_spending_since("u1", time.time() - 86_400)
        assert [amount for _, amount in spending] == [Decimal("4.0")]

        repo = ReservationsRepo(pool)
        intent = create_mock_intent(IntentSide.BUY, size=Decimal(12), price=Decimal("0.5"))
        await repo.create_buy_reservation_checked(
            intent, Decimal(6), int(time.time()) + 60, Decimal(100)
        )
        assert await repo.active_buy_quote_by_market("u1") == {
            intent.key.condition_id: Decimal(6)
        }
        assert await repo.active_buy_quote_by_market("u2") == {}
