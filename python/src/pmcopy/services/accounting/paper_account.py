"""The simulated account of paper mode: cash, holdings and the payout of resolved markets.

The real wallet is only the name of this account. Its balance and its positions have nothing to do
with the simulated trades, so nothing here reads them.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol
from urllib.parse import urlencode

from pmcopy.services.risk.account_snapshot import RiskPosition
from pmcopy.utils.logger import get_logger

logger = get_logger("PaperAccount")

_GAMMA_MARKETS_URL = "https://gamma-api.polymarket.com/markets"


class PaperLedger(Protocol):
    """The stored part of the account."""

    async def cash_flow(self) -> Decimal: ...

    async def forget_open_orders(self) -> None: ...

    async def settle(self, condition_id: str, token_id: str, payout: Decimal) -> bool: ...


def _items(raw: object) -> list[str]:
    """Return a Gamma list, which is sent as JSON text."""

    value = json.loads(raw) if isinstance(raw, str) else raw
    return [str(item) for item in value] if isinstance(value, list) else []


def market_payouts(market: Mapping[str, Any]) -> dict[str, Decimal]:
    """Return the final value of one share per token, empty until the market is resolved.

    Protocol V2 markets report ``resolutionStatus`` and trade their ``positionIds``, the others
    report ``umaResolutionStatus`` and trade their ``clobTokenIds``.
    """

    status, token_ids = (
        ("resolutionStatus", "positionIds")
        if market.get("version") == "v2"
        else ("umaResolutionStatus", "clobTokenIds")
    )
    if market.get("closed") is not True or market.get(status) != "resolved":
        return {}
    try:
        tokens = _items(market.get(token_ids))
        prices = [Decimal(price) for price in _items(market.get("outcomePrices"))]
    except (InvalidOperation, ValueError):
        return {}
    if len(tokens) != len(prices) or min(prices, default=Decimal(-1)) < 0 or sum(prices) != 1:
        return {}
    return dict(zip(tokens, prices, strict=True))


class PaperAccount:
    """Keep the books of one simulated account."""

    def __init__(
        self,
        ledger: PaperLedger,
        *,
        starting_cash: Decimal,
        held_positions: Callable[[], Awaitable[Sequence[RiskPosition]]],
        fetch: Callable[[str], Awaitable[object]],
        on_settled: Callable[[], Awaitable[None]],
    ) -> None:
        self._ledger = ledger
        self._starting_cash = starting_cash
        self._held_positions = held_positions
        self._fetch = fetch
        self._on_settled = on_settled

    async def cash(self) -> Decimal:
        """Return the starting balance plus every simulated trade since then."""

        return max(Decimal(0), self._starting_cash + await self._ledger.cash_flow())

    async def start(self) -> None:
        """Drop what the last run left unfinished."""

        await self._ledger.forget_open_orders()

    async def holdings(self) -> list[dict[str, object]]:
        """Return the open positions in the shape of Polymarket's position list."""

        return [
            {
                "asset": position.token_id,
                "conditionId": position.condition_id,
                "size": position.size_tokens,
                "avgPrice": position.avg_entry_price,
                "currentValue": position.size_tokens * position.avg_entry_price,
            }
            for position in await self._held_positions()
        ]

    async def shares(self, wallet: str, token_id: str) -> Decimal:
        """Return the simulated shares; ``wallet`` only names the account."""

        return sum(
            (p.size_tokens for p in await self._held_positions() if p.token_id == token_id),
            Decimal(0),
        )

    async def settle_resolved(self) -> int:
        """Pay out every held outcome whose market has a final result."""

        settled = 0
        tokens_by_market: dict[str, list[str]] = {}
        for position in await self._held_positions():
            tokens_by_market.setdefault(position.condition_id, []).append(position.token_id)
        for condition_id, tokens in tokens_by_market.items():
            # Gamma leaves closed markets out unless they are asked for.
            query = urlencode({"condition_ids": condition_id, "closed": "true", "limit": "1"})
            rows = await self._fetch(f"{_GAMMA_MARKETS_URL}?{query}")
            market = rows[0] if isinstance(rows, list) and rows else None
            if not isinstance(market, dict) or market.get("conditionId") != condition_id:
                continue
            payouts = market_payouts(market)
            for token_id in tokens:
                payout = payouts.get(token_id)
                if payout is not None and await self._ledger.settle(condition_id, token_id, payout):
                    settled += 1
                    logger.info(
                        "paper_position_settled | cond=%s token=%s payout=%s",
                        condition_id,
                        token_id,
                        payout,
                    )
        if settled:
            await self._on_settled()
        return settled


__all__ = ["PaperAccount", "PaperLedger", "market_payouts"]
