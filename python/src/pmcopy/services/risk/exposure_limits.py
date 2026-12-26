"""Account limits that hold for every copied BUY, with or without the tiered policy."""

from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal
from typing import Protocol

from pmcopy.config.schemas_core import RiskConfig
from pmcopy.services.risk.account_snapshot import AccountRiskSnapshot
from pmcopy.services.risk.risk_engine import RiskHeadroom

_POLICY = "account_limits"
_ZERO = Decimal(0)


class DayStartEquitySource(Protocol):
    """Remember what an account was worth when its trading day began."""

    async def day_start(self, user_id: str, equity: Decimal) -> Decimal:
        """Return today's first equity; ``equity`` becomes it when there is none yet."""
        ...


def exposure_headroom(
    *,
    snapshot: AccountRiskSnapshot,
    condition_id: str,
    reserved_by_market: Mapping[str, Decimal],
    day_start_equity_usdc: Decimal | None,
    risk: RiskConfig,
) -> RiskHeadroom:
    """Return how much one more BUY may spend.

    Buys on their way count as if they were filled, so a burst of leader fills cannot pass a
    limit together. Their leader is not recorded, so all of them count for this leader. The
    daily loss is only checked when both today's first equity and the current one are known.
    """

    def refuse(reason: str) -> RiskHeadroom:
        return RiskHeadroom(False, reason, _ZERO, _POLICY)

    if snapshot.market_exposure_usdc is None or snapshot.leader_exposure_usdc is None:
        return refuse("position_cost_basis_unavailable")

    in_market = snapshot.market_exposure_usdc + reserved_by_market.get(condition_id, _ZERO)
    behind_leader = snapshot.leader_exposure_usdc + sum(reserved_by_market.values(), _ZERO)
    on_their_way = {market for market, quote in reserved_by_market.items() if quote > 0}
    open_positions = snapshot.open_positions_count + len(on_their_way - snapshot.held_markets)
    if in_market <= 0 and open_positions >= risk.max_open_positions:
        return refuse("max_open_positions_reached")

    equity = snapshot.last_bid_equity_usdc
    if day_start_equity_usdc and equity is not None:
        allowed_loss = day_start_equity_usdc * Decimal(str(risk.max_daily_drawdown_pct)) / 100
        if equity < day_start_equity_usdc and day_start_equity_usdc - equity >= allowed_loss:
            return refuse("max_daily_drawdown_reached")

    market_room = Decimal(str(risk.max_market_exposure_usdc)) - in_market
    if market_room <= 0:
        return refuse("max_market_exposure_reached")
    leader_room = Decimal(str(risk.max_leader_exposure_usdc)) - behind_leader
    if leader_room <= 0:
        return refuse("max_leader_exposure_reached")
    return RiskHeadroom(True, "ok", min(market_room, leader_room), _POLICY)


__all__ = ["DayStartEquitySource", "exposure_headroom"]
