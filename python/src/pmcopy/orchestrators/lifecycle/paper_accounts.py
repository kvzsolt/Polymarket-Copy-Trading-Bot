"""Background work of paper mode: confirm simulated fills and pay out resolved markets."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from dataclasses import dataclass

from pmcopy.application.trading_context import TradingContext
from pmcopy.integrations.polymarket.paper_execution import PaperExecutionGateway
from pmcopy.services.accounting.paper_account import PaperAccount
from pmcopy.services.risk.risk_monitor import reconcile_unconfirmed_risk_orders
from pmcopy.utils.logger import get_logger

logger = get_logger("PaperAccount")

_CONFIRM_INTERVAL_SECONDS = 1.0
_SETTLEMENT_INTERVAL_SECONDS = 300.0


@dataclass(slots=True)
class PaperAccountWorker:
    """Stand in for the venue's account stream, which paper mode does not have."""

    account: PaperAccount
    context: TradingContext
    _confirmed_fills: int = 0
    _next_settlement: float = 0.0

    async def step(self) -> None:
        """Book new fills; look for resolved markets every five minutes."""

        from pmcopy.orchestrators.pipeline.trade_pipeline import reconcile_submitted_unconfirmed

        gateway = self.context.clob_gateway
        if isinstance(gateway, PaperExecutionGateway):
            fills = gateway.simulator.fill_count
            if fills != self._confirmed_fills:
                await reconcile_submitted_unconfirmed(self.context)
                await reconcile_unconfirmed_risk_orders(self.context)
                self._confirmed_fills = fills
        if time.monotonic() >= self._next_settlement:
            self._next_settlement = time.monotonic() + _SETTLEMENT_INTERVAL_SECONDS
            await self.account.settle_resolved()


async def paper_account_loop(workers: Sequence[PaperAccountWorker]) -> None:
    """Run every worker until cancelled; an error of one account does not stop the others."""

    while True:
        for worker in workers:
            try:
                await worker.step()
            except Exception as exc:
                logger.warning(
                    "paper_account_step_failed | user=%s error=%r", worker.context.user_id, exc
                )
        await asyncio.sleep(_CONFIRM_INTERVAL_SECONDS)


__all__ = ["PaperAccountWorker", "paper_account_loop"]
