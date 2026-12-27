"""Account limits hold for every copied BUY, also with the tiered policy off."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from pmcopy.config.schemas_core import RiskConfig
from pmcopy.domain.position import Position
from pmcopy.orchestrators.pipeline import trade_pipeline
from pmcopy.orchestrators.pipeline.pipeline_sizing_and_caps import _resolve_exposure_cap
from pmcopy.services.accounts.balance_regime import BalanceRegime
from pmcopy.services.execution.admission_gates import (
    ExecutionAdmissionEvaluator,
    ValidatedAdmission,
)
from pmcopy.services.risk.account_snapshot import AccountRiskSnapshotBuilder
from pmcopy.services.risk.exposure_limits import exposure_headroom
from pmcopy.storage.postgres.day_equity_repo import DayEquityRepo
from tests.config_helpers import load_test_config

RISK = RiskConfig(
    max_market_exposure_usdc=35,
    max_leader_exposure_usdc=140,
    max_open_positions=2,
    max_daily_drawdown_pct=10,
)


class Quotes:
    """Serve one stale bid per token, as a quiet market does."""

    def __init__(self, **bids: str | None) -> None:
        self._bids = bids

    def get_quote(self, token_id: str) -> SimpleNamespace | None:
        if token_id not in self._bids:
            return None
        bid = self._bids[token_id]
        return SimpleNamespace(
            best_bid=None if bid is None else Decimal(bid),
            best_ask=Decimal("0.99"),
            is_fresh=lambda _age: False,
        )


def held(market: str, shares: str, price: str, leader: str = "leader") -> Position:
    return Position("account", market, market, leader, Decimal(shares), Decimal(price))


def headroom(
    positions: list[Position],
    *,
    cash: str = "300",
    quotes: Quotes | None = None,
    reserved: dict[str, Decimal] | None = None,
    day_start: str | None = None,
    risk: RiskConfig = RISK,
):
    snapshot = AccountRiskSnapshotBuilder(quotes, max_age_seconds=2).build(
        account="account",
        free_cash=Decimal(cash),
        positions=positions,
        condition_id="market",
        leader_id="leader",
    )
    return exposure_headroom(
        snapshot=snapshot,
        condition_id="market",
        reserved_by_market=reserved or {},
        day_start_equity_usdc=None if day_start is None else Decimal(day_start),
        risk=risk,
    )


def test_a_buy_gets_only_the_room_left_in_its_market() -> None:
    assert headroom([]).cap_notional_usdc == Decimal(35)
    assert headroom([held("market", "50", "0.5")]).cap_notional_usdc == Decimal(10)

    full = headroom([held("market", "70", "0.5")])

    assert (full.allow, full.reason) == (False, "max_market_exposure_reached")


def test_buys_on_their_way_use_up_the_limits() -> None:
    assert headroom([], reserved={"market": Decimal(30)}).cap_notional_usdc == Decimal(5)
    assert headroom([], reserved={"other": Decimal(120)}).cap_notional_usdc == Decimal(20)
    assert (
        headroom([], reserved={"other": Decimal(140)}).reason == "max_leader_exposure_reached"
    )


def test_open_position_limit_blocks_new_markets_but_not_a_held_one() -> None:
    others = [held("a", "10", "0.5"), held("b", "10", "0.5")]

    assert headroom(others).reason == "max_open_positions_reached"
    assert headroom([others[0], held("market", "10", "0.5")]).allow


def test_a_buy_on_its_way_to_a_new_market_counts_as_a_position() -> None:
    one = [held("a", "10", "0.5")]
    pending = {"b": Decimal(5)}

    assert headroom(one, reserved=pending).reason == "max_open_positions_reached"
    assert headroom([], reserved={**pending, "c": Decimal(5)}).reason == "max_open_positions_reached"
    # A second buy in a held market opens nothing, and neither does one in this market.
    assert headroom(one, reserved={"a": Decimal(5)}).allow
    assert headroom(one, reserved={**pending, "market": Decimal(5)}).allow


def test_daily_loss_stops_new_buys() -> None:
    position = [held("a", "100", "0.5")]

    assert headroom(position, quotes=Quotes(a="0.30"), day_start="350").allow
    stopped = headroom(position, cash="280", quotes=Quotes(a="0.30"), day_start="350")
    assert stopped.reason == "max_daily_drawdown_reached"
    # A book without bids is worth nothing, not unknown.
    assert (
        headroom(position, cash="315", quotes=Quotes(a=None), day_start="350").reason
        == "max_daily_drawdown_reached"
    )


def test_a_position_that_never_had_a_price_is_not_taken_for_a_loss() -> None:
    assert headroom([held("a", "100", "0.5")], cash="1", day_start="350").allow


def test_unknown_cost_of_a_position_in_this_market_blocks_the_buy() -> None:
    assert (
        headroom([held("market", "10", "0")]).reason == "position_cost_basis_unavailable"
    )


@pytest.mark.asyncio
async def test_the_limits_apply_with_the_tiered_policy_off(monkeypatch) -> None:
    """The live profile keeps the tiered policy off, which used to switch these limits off too."""

    monkeypatch.setattr(trade_pipeline, "get_my_balance", AsyncMock(return_value=Decimal(300)))
    config = load_test_config()
    assert config.risk.enable_balance_tiered_policy is False
    room = Decimal(str(config.risk.max_market_exposure_usdc)) - 10
    context = SimpleNamespace(
        user_id="account",
        wallet_address="0x" + "1" * 40,
        extra={},
        config=config,
        market_quotes=Quotes(market="0.5"),
        positions_repo=SimpleNamespace(
            list_held_positions=AsyncMock(return_value=[held("market", "20", "0.5")])
        ),
        reservations_repo=SimpleNamespace(
            active_buy_quote_by_market=AsyncMock(return_value={"market": Decimal(4)})
        ),
        day_equity=SimpleNamespace(day_start=AsyncMock(return_value=Decimal(310))),
    )
    snapshot = await trade_pipeline._fetch_balance_snapshot(context, "market", "leader")

    cap = await _resolve_exposure_cap(context, "market", snapshot)

    assert cap.allow
    assert cap.cap_notional_usdc == room - 4
    context.day_equity.day_start.assert_awaited_once_with("account", Decimal(310))


@pytest.mark.asyncio
@pytest.mark.parametrize(("side", "allowed"), [("BUY", False), ("SELL", True)])
async def test_risk_kill_switch_refuses_buys_only(side: str, allowed: bool) -> None:
    result = await ExecutionAdmissionEvaluator().evaluate(
        SimpleNamespace(side=side, amount=Decimal(5), reason="copy_trade", recovery_metadata=None),
        config=SimpleNamespace(risk=SimpleNamespace(kill_switch=True)),
        trading_permission=None,
        circuit_breaker=SimpleNamespace(allow_request=lambda: True),
        geoblock_gate=None,
    )

    assert isinstance(result, ValidatedAdmission) is allowed
    if not allowed:
        assert result.status == "kill_switch"


@pytest.mark.asyncio
async def test_daily_budget_counts_what_earlier_runs_spent() -> None:
    async def history(since: float) -> list[tuple[float, Decimal]]:
        return [(since + 3600, Decimal(8))]

    config = SimpleNamespace(max_daily_spend_usdc=10)
    regime = BalanceRegime.from_config(config, history=history)

    refused = await regime.reserve(order_id="a", notional_usdc=3, free_cash_usdc=100)
    accepted = await regime.reserve(order_id="b", notional_usdc=2, free_cash_usdc=100)

    assert (refused.allow, refused.reason) == (False, "balance_regime_daily_spend_exceeded")
    assert accepted.allow
    assert regime.daily_spent_usdc == Decimal(10)


@pytest.mark.asyncio
async def test_no_buy_while_the_spending_of_earlier_runs_is_unknown() -> None:
    history = AsyncMock(side_effect=[ConnectionError("database away"), []])
    regime = BalanceRegime(max_daily_spend_usdc=10, history=history)

    with pytest.raises(ConnectionError):
        await regime.reserve(order_id="a", notional_usdc=3, free_cash_usdc=100)

    assert (await regime.reserve(order_id="a", notional_usdc=3, free_cash_usdc=100)).allow


@pytest.mark.asyncio
async def test_day_start_equity_is_read_once_a_day() -> None:
    connection = SimpleNamespace(fetchval=AsyncMock(side_effect=[Decimal(350), Decimal(320)]))

    class Pool:
        def acquire(self) -> Pool:
            return self

        async def __aenter__(self) -> SimpleNamespace:
            return connection

        async def __aexit__(self, *_exc: object) -> None:
            return None

    today = [date(2026, 12, 26)]
    repo = DayEquityRepo(Pool(), today=lambda: today[0])

    assert await repo.day_start("account", Decimal(330)) == Decimal(350)
    assert await repo.day_start("account", Decimal(300)) == Decimal(350)
    today[0] = date(2026, 12, 27)
    assert await repo.day_start("account", Decimal(320)) == Decimal(320)
    assert connection.fetchval.await_count == 2
