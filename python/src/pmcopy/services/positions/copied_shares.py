"""Keep the bot away from shares that somebody bought by hand in the same wallet."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from pmcopy.services.risk.account_snapshot import RiskPosition
from pmcopy.utils.logger import get_logger

logger = get_logger("CopiedShares")

_reported: set[tuple[str, str]] = set()


async def sellable_shares(context: Any, position: RiskPosition) -> Decimal:
    """Return how many shares of ``position`` the bot may sell.

    A known leader means that every share was copied. Without one the position is mixed (two
    leaders, or a manual trade in the same token), and only what the bot's own fills add up to is
    the bot's to sell. ``allow_external_position_tracking`` hands the whole wallet to the bot.
    """

    held = position.size_tokens
    fills = getattr(context, "fills_repo", None)
    config = getattr(context, "config", None)
    if (
        position.leader_id
        or fills is None
        or config is None
        or config.reconciliation.position_drift.allow_external_position_tracking
    ):
        return held
    copied: Decimal = await fills.net_bought_shares(
        context.user_id, position.condition_id, position.token_id
    )
    if copied <= 0 and (context.user_id, position.token_id) not in _reported:
        _reported.add((context.user_id, position.token_id))
        logger.warning(
            "position_not_bought_by_the_bot | cond=%s token=%s size=%s - it is left alone: no "
            "stop-loss, no take-profit, no copied sell "
            "(reconciliation.position_drift.allow_external_position_tracking changes that)",
            position.condition_id,
            position.token_id,
            held,
        )
    return min(held, max(Decimal(0), copied))


__all__ = ["sellable_shares"]
