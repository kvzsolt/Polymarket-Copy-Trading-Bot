"""The bot sells what it bought itself and leaves everything else in the wallet alone."""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from pmcopy.domain.models import TradeSignal
from pmcopy.domain.position import Position
from pmcopy.orchestrators.pipeline.pipeline_sell_stage import _prepare_sell_execution_request
from pmcopy.services.positions.copied_shares import sellable_shares


def account(bought: str, *, external: bool = False) -> SimpleNamespace:
    drift = SimpleNamespace(allow_external_position_tracking=external)
    return SimpleNamespace(
        user_id="account",
        fills_repo=SimpleNamespace(net_bought_shares=AsyncMock(return_value=Decimal(bought))),
        config=SimpleNamespace(reconciliation=SimpleNamespace(position_drift=drift)),
    )


def held(leader: str | None) -> Position:
    return Position("account", "market", "token", leader, Decimal(10), Decimal("0.5"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("leader", "bought", "external", "sellable"),
    [
        ("leader", "0", False, 10),  # every share was copied
        (None, "0", False, 0),  # bought by hand
        (None, "4", False, 4),  # copied 4, then 6 by hand
        (None, "12", False, 10),  # copied from two leaders, some sold by hand
        (None, "-3", False, 0),
        (None, "0", True, 10),  # the operator handed over the whole wallet
    ],
)
async def test_sellable_shares(
    leader: str | None, bought: str, external: bool, sellable: int
) -> None:
    assert await sellable_shares(account(bought, external=external), held(leader)) == sellable


@pytest.mark.asyncio
async def test_a_leader_sell_does_not_touch_shares_bought_by_hand() -> None:
    context = account("0")
    context.positions_repo = SimpleNamespace(get_position=AsyncMock(return_value=held(None)))
    context.orders_repo = SimpleNamespace(mark_processed_trade=AsyncMock())
    signal = TradeSignal(
        leader_id="leader",
        condition_id="market",
        token_id="token",
        side="SELL",
        size=Decimal(100),
        price=Decimal("0.5"),
        usdc_size=Decimal(50),
        tx_hash="0xabc",
        event_ts=1,
    )
    results: list = []

    request, _ = await _prepare_sell_execution_request(
        context=context,
        signal=signal,
        raw={"_leader_sell_fraction": "1"},
        leader_id="leader",
        trade_key="key",
        labels={},
        results=results,
        live_price=0.5,
        market_min_size=5,
        market_min_size_decimal=Decimal(5),
        market_tick_size_decimal=Decimal("0.01"),
        neg_risk_by_token={},
    )

    assert request is None
    assert results[0].reason == "position_not_copied"
