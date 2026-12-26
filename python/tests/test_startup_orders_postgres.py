"""What a restart does with the orders of the last run."""

from __future__ import annotations

import pytest

from pmcopy.orchestrators.lifecycle.startup_health import normalize_startup_order_statuses
from tests.test_reservation_service import _pg_pool

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_an_order_that_may_be_on_the_venue_is_kept_after_a_crash() -> None:
    """``pending`` is written before the request: its order may have been filled."""

    rows = {
        "sent, no answer": ("pending", None, "submitted_unconfirmed"),
        "delayed, no id": ("delayed", None, "submitted_unconfirmed"),
        "delayed with id": ("delayed", "0x1", "delayed"),
        "never sent": ("pending_lock", None, None),
        "failed": ("failed", None, None),
        "filled": ("filled", "0x2", "filled"),
    }
    async with _pg_pool() as pool:
        async with pool.acquire() as conn:
            for user in ("u1", "u2"):
                for key, (status, order_id, _expected) in rows.items():
                    await conn.execute(
                        "INSERT INTO orders (idempotency_key, user_id, order_id, status) "
                        "VALUES ($1, $2, $3, $4)",
                        f"{user} {key}",
                        user,
                        order_id and f"{user}{order_id}",
                        status,
                    )

        await normalize_startup_order_statuses(pool, user_id="u1")

        async with pool.acquire() as conn:
            found = {
                row["idempotency_key"]: row["status"]
                for row in await conn.fetch("SELECT idempotency_key, status FROM orders")
            }
        for key, (status, _order_id, expected) in rows.items():
            assert found.get(f"u1 {key}") == expected, key
            assert found[f"u2 {key}"] == status, "another account is not touched"
