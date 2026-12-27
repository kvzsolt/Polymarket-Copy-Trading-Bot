"""Which market answers count as a final result, and what paper orders look like."""

from __future__ import annotations

from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from pmcopy.integrations.polymarket.models import MarketableOrderRequest
from pmcopy.integrations.polymarket.paper_execution import PaperOrderSimulator
from pmcopy.services.accounting.paper_account import market_payouts
from pmcopy.utils.wallet_balance import get_my_balance, set_paper_cash

RESOLVED = {
    "closed": True,
    "umaResolutionStatus": "resolved",
    "clobTokenIds": '["11", "22"]',
    "outcomePrices": '["0", "1"]',
}


def test_older_and_newer_markets_are_read() -> None:
    newer = {
        "version": "v2",
        "closed": True,
        "umaResolutionStatus": None,
        "resolutionStatus": "resolved",
        "clobTokenIds": '["33", "44"]',
        "positionIds": ["11", "22"],
        "outcomePrices": ["0.5", "0.5"],
    }

    assert market_payouts(RESOLVED) == {"11": Decimal(0), "22": Decimal(1)}
    assert market_payouts(newer) == {"11": Decimal("0.5"), "22": Decimal("0.5")}


@pytest.mark.parametrize(
    "change",
    [
        {"closed": False},
        {"umaResolutionStatus": "proposed"},
        {"outcomePrices": '["0.3", "0.9"]'},
        {"outcomePrices": '["-1", "2"]'},
        {"outcomePrices": "not json"},
        {"outcomePrices": None},
        {"clobTokenIds": '["11"]'},
    ],
)
def test_an_unclear_result_pays_nothing_out(change: dict[str, object]) -> None:
    assert market_payouts(RESOLVED | change) == {}


@pytest.mark.asyncio
async def test_order_ids_differ_between_two_runs() -> None:
    request = MarketableOrderRequest(
        token_id="11", side="BUY", size=Decimal(5), price_limit=Decimal("0.5")
    )

    first = await PaperOrderSimulator().submit_marketable_order(request)
    second = await PaperOrderSimulator().submit_marketable_order(request)

    assert first.order_id != second.order_id
    assert first.status == "matched"


@pytest.mark.asyncio
async def test_only_the_paper_account_has_simulated_cash() -> None:
    wallet = "0x" + "Ab" * 20
    chain = AsyncMock()
    chain.balances.collateral = AsyncMock(return_value=Decimal(7))
    set_paper_cash(wallet, AsyncMock(return_value=Decimal(350)))
    try:
        assert await get_my_balance(wallet.lower(), provider_runtime=chain) == Decimal(350)
        assert await get_my_balance("0x" + "c" * 40, provider_runtime=chain) == Decimal(7)
    finally:
        set_paper_cash(wallet, None)
    assert await get_my_balance(wallet, provider_runtime=chain) == Decimal(7)
