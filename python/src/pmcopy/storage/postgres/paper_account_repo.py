"""Database side of the simulated account that paper mode trades with."""

from __future__ import annotations

import json
import time
from decimal import Decimal

import asyncpg

from pmcopy.storage.postgres.orders_records import _OPEN_ORDER_STATUSES
from pmcopy.storage.postgres.positions_repo import _ADVISORY_LOCK_SQL, _lock_key


class PaperAccountRepo:
    """Read the cash movements of one account and book the end of a market."""

    def __init__(self, pool: asyncpg.Pool, user_id: str) -> None:
        self._pool = pool
        self._user_id = user_id

    async def cash_flow(self) -> Decimal:
        """Return what sells and payouts brought in minus what buys cost."""

        async with self._pool.acquire() as conn:
            flow = await conn.fetchval(
                """
                SELECT COALESCE(SUM(
                    CASE WHEN UPPER(side) = 'BUY' THEN -1 ELSE 1 END
                        * size_tokens::numeric * price::numeric
                    - COALESCE(fee, '0')::numeric
                ), 0)
                FROM fills WHERE user_id = $1
                """,
                self._user_id,
            )
        return Decimal(str(flow))

    async def forget_open_orders(self) -> None:
        """Close the orders of the last run that were not booked; they existed in its memory."""

        async with self._pool.acquire() as conn, conn.transaction():
            await conn.execute(
                """
                UPDATE orders o SET status = 'cancelled', updated_at = now()
                WHERE user_id = $1 AND status = ANY($2::text[])
                  AND NOT EXISTS (
                      SELECT 1 FROM fills f WHERE f.user_id = o.user_id AND f.order_id = o.order_id
                  )
                """,
                self._user_id,
                list(_OPEN_ORDER_STATUSES),
            )
            await conn.execute(
                """
                UPDATE order_reservations
                SET status = 'released', updated_at = EXTRACT(EPOCH FROM now())::bigint
                WHERE user_id = $1 AND status = 'active'
                """,
                self._user_id,
            )

    async def settle(self, condition_id: str, token_id: str, payout: Decimal) -> bool:
        """Turn a held outcome into cash at ``payout`` per share and close its lots.

        An order in the outcome that is not booked yet comes first; its fill needs the lots. The
        next call tries again.
        """

        order_id = f"paper-settlement:{token_id}"
        async with self._pool.acquire() as conn, conn.transaction():
            # The locks of a new sell and of a fill that is being booked.
            for scope in ("sell_reservation", "position"):
                await conn.execute(
                    _ADVISORY_LOCK_SQL,
                    _lock_key(f"{scope}:{self._user_id}:{condition_id}:{token_id}"),
                )
            is_open = await conn.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1 FROM order_reservations
                    WHERE user_id = $1 AND token_id = $2 AND status = 'active'
                      AND expires_at > EXTRACT(EPOCH FROM now())
                ) OR EXISTS (
                    SELECT 1 FROM orders o
                    WHERE o.user_id = $1 AND o.request_json->>'token_id' = $2
                      AND o.status = ANY($3::text[])
                      AND o.created_at > now() - interval '15 minutes'
                      AND NOT EXISTS (
                          SELECT 1 FROM fills f
                          WHERE f.user_id = o.user_id AND f.order_id = o.order_id
                      )
                )
                """,
                self._user_id,
                token_id,
                list(_OPEN_ORDER_STATUSES),
            )
            if is_open:
                return False
            held = await conn.fetchrow(
                """
                DELETE FROM positions
                WHERE user_id = $1 AND condition_id = $2 AND token_id = $3
                RETURNING leader_id, size_tokens
                """,
                self._user_id,
                condition_id,
                token_id,
            )
            if held is None:
                return False
            await conn.execute(
                """
                INSERT INTO fills (user_id, leader_id, order_id, condition_id, token_id, side,
                                   size_tokens, price, fee, fill_ts, fill_json, fee_evidence_known)
                VALUES ($1, $2, $3, $4, $5, 'SELL', $6, $7, '0', $8, $9::jsonb, TRUE)
                """,
                self._user_id,
                held["leader_id"],
                order_id,
                condition_id,
                token_id,
                str(held["size_tokens"]),
                str(payout),
                int(time.time()),
                json.dumps({"paper": True, "settlement": True}),
            )
            await conn.execute(
                """
                UPDATE copy_task_risk_lots
                SET remaining_shares = 0, status = 'closed', closed_at = NOW(),
                    updated_at = NOW(), version = version + 1
                WHERE follower_account = $1 AND market_id = $2 AND outcome_id = $3
                  AND status = 'open'
                """,
                self._user_id,
                condition_id,
                token_id,
            )
        return True


__all__ = ["PaperAccountRepo"]
