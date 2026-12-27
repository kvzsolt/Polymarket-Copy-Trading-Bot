"""A sell gets a new order only when the last one is over."""

from __future__ import annotations

import json

import pytest

from pmcopy.storage.postgres.orders_repo import OrdersRepo
from tests.test_reservation_service import _pg_pool

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def order(pool, key: str, signal: str, status: str, *, side: str = "SELL") -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO orders (idempotency_key, user_id, order_id, status, request_json,
                                created_at, updated_at)
            VALUES ($1, 'u1', $1, $2, $3::jsonb, now(), now())
            """,
            key,
            status,
            json.dumps({"signal_id": signal, "token_id": "11", "side": side}),
        )


async def fill(pool, order_id: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO fills (user_id, order_id, side, fill_ts) VALUES ('u1', $1, 'X', 1)",
            order_id,
        )


async def test_attempts_are_counted_per_sell() -> None:
    async with _pg_pool() as pool:
        orders = OrdersRepo(pool)
        assert await orders.attempt_signal_id("u1", "risk:a") == "risk:a"

        await order(pool, "1", "risk:a", "submitted_unconfirmed")
        await order(pool, "x", "risk:ab", "cancelled")
        assert await orders.attempt_signal_id("u1", "risk:a") == "risk:a", "still open"

        async with pool.acquire() as conn:
            await conn.execute("UPDATE orders SET status = 'cancelled' WHERE order_id = '1'")
        assert await orders.attempt_signal_id("u1", "risk:a") == "risk:a#2"

        await order(pool, "2", "risk:a#2", "matched")
        await fill(pool, "2")
        assert await orders.attempt_signal_id("u1", "risk:a") == "risk:a#2", "just filled"
        async with pool.acquire() as conn:
            await conn.execute("UPDATE fills SET created_at = now() - interval '2 minutes'")
        assert await orders.attempt_signal_id("u1", "risk:a") == "risk:a#3"
        assert await orders.attempt_signal_id("u2", "risk:a") == "risk:a"


@pytest.mark.parametrize("first_was_pending", [False, True])
async def test_a_task_sell_that_sold_nothing_does_not_block_the_next_one(
    first_was_pending: bool,
) -> None:
    def sell(signal: str, *, provisional: bool = False, side: str = "SELL") -> dict[str, object]:
        return {
            "signal_id": signal,
            "token_id": "11",
            "condition_id": "c",
            "side": side,
            "recovery_metadata": {
                "source_promotion_id": "task:a",
                "source_is_provisional": provisional,
            },
        }

    async def end(key: str) -> None:
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE orders SET status = 'cancelled', order_id = $1 WHERE idempotency_key = $1",
                key,
            )

    async with _pg_pool() as pool:
        orders = OrdersRepo(pool)
        first = sell("task:a", provisional=first_was_pending)
        assert await orders.try_acquire_submission_lock("1", "u1", "l", first)
        if first_was_pending:
            retry = "task:confirmed"
            assert not await orders.try_acquire_submission_lock("2", "u1", "l", sell(retry))
            await end("1")
        else:
            await end("1")
            retry = await orders.attempt_signal_id("u1", "task:a")
            assert retry == "task:a#2"
        assert await orders.try_acquire_submission_lock("2", "u1", "l", sell(retry))
        assert not await orders.try_acquire_submission_lock("3", "u1", "l", sell(retry))

        # An attempt that did sell something still keeps the same trade from being copied twice.
        await fill(pool, "1")
        await end("2")
        assert not await orders.try_acquire_submission_lock("4", "u1", "l", sell("task:other"))

        # A buy is never repeated.
        buy = sell("task:b", side="BUY") | {"recovery_metadata": {"source_promotion_id": "task:b"}}
        assert await orders.try_acquire_submission_lock("5", "u1", "l", buy)
        await end("5")
        assert not await orders.try_acquire_submission_lock("6", "u1", "l", buy)


async def test_an_open_buy_is_found_until_it_is_final() -> None:
    async with _pg_pool() as pool:
        orders = OrdersRepo(pool)
        await order(pool, "1", "a", "submitted_unconfirmed", side="BUY")
        await order(pool, "2", "b", "submitted_unconfirmed")

        assert await orders.has_open_buy("u1", "11")
        assert not await orders.has_open_buy("u1", "12")
        assert not await orders.has_open_buy("u2", "11")
        await fill(pool, "1")
        assert not await orders.has_open_buy("u1", "11")
