"""Paper mode keeps a real book: a buy becomes a position, survives a restart and is sold."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_DOWN, Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest

from pmcopy.config.app_config import load_config
from pmcopy.config.env import WalletConfig
from pmcopy.domain.account_identity import CopierAccountId
from pmcopy.domain.execution import ExecutionMetadata
from pmcopy.integrations.polymarket.paper_execution import (
    PaperExecutionGateway,
    PaperOrderSimulator,
)
from pmcopy.orchestrators.bootstrap.runtime_bootstrap import (
    build_trading_context,
    build_user_state,
)
from pmcopy.orchestrators.copy_tasks.v1_runtime_bootstrap import start_v1_copy_task_runtime
from pmcopy.orchestrators.lifecycle.paper_accounts import PaperAccountWorker
from pmcopy.orchestrators.pipeline.pipeline_market_data import _fetch_live_position_size
from pmcopy.services.accounts.account_lease import AccountLeaseManager
from pmcopy.services.accounts.multi_user_config import RuntimeUser, UserFollowConfig
from pmcopy.services.copy_tasks.domain import CopyTask, TaskSizingPolicy, TaskSpendPolicy
from pmcopy.services.risk.risk_exit_dispatcher import _fetch_live_risk_position_size
from pmcopy.storage.postgres.connection import init_pool, shutdown_pool
from pmcopy.storage.postgres.fills_repo import FillsRepo
from pmcopy.storage.postgres.migrations import apply_migrations
from pmcopy.utils.wallet_balance import get_my_balance, set_paper_cash
from tests.conftest import make_clob_gateway
from tests.integration_postgres import PostgresContainer

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

LEADER = "0x" + "1" * 40
FOLLOWER = "0x" + "2" * 40
MARKET = "condition-a"
TOKEN = "123456"
NOW = datetime(2026, 9, 8, 12, tzinfo=UTC)
ALCHEMY = "polygon-mainnet.g.alchemy.com/v2/test-key-123"


@dataclass
class PaperAccount:
    """One paper account; ``running`` starts the program's own runtime on its database."""

    pool: Any
    config: Any
    state: Any = None
    handle: Any = None
    worker: Any = None
    context: Any = None
    trades: int = field(default=0)

    @asynccontextmanager
    async def running(self) -> AsyncIterator[PaperAccount]:
        market = make_clob_gateway()
        market.get_fee_rate_bps = AsyncMock(return_value=Decimal("0"))
        market.get_price = AsyncMock(return_value={"price": "0.5"})
        market.get_execution_metadata = AsyncMock(
            return_value=ExecutionMetadata(
                token_id=TOKEN,
                tick_size=Decimal("0.01"),
                min_order_size=Decimal("1"),
                neg_risk=False,
            )
        )
        user = RuntimeUser("account-a", WalletConfig(funder_address=FOLLOWER))
        self.state = build_user_state(
            user,
            None,
            self.pool,
            self.config,
            clob_gateway=PaperExecutionGateway(
                market_data_gateway=market, simulator=PaperOrderSimulator()
            ),
        )
        follow = UserFollowConfig("account-a", LEADER, True, 100, 10, 100)
        self.context = context = await build_trading_context(self.state, follow, self.config)
        self.worker = PaperAccountWorker(self.state.paper_account, context)
        self.handle = await start_v1_copy_task_runtime(
            pool=self.pool,
            config=self.config,
            copy_tasks_config=self.config.copy_trading.copy_tasks,
            contexts=(context,),
            clock=lambda: NOW,
        )
        try:
            yield self
        finally:
            await self.handle.close()
            await self.worker.step()

    async def leader(self, side: str, shares: str, **extra: str) -> None:
        self.trades += 1
        await self.handle.submit_raw_batch(
            LEADER,
            (
                {
                    "conditionId": MARKET,
                    "asset": TOKEN,
                    "side": side,
                    "size": shares,
                    "price": "0.5",
                    "usdcSize": str(Decimal(shares) / 2),
                    "outcome": "YES",
                    "transactionHash": f"0xsource{self.trades}",
                    "timestamp": int(NOW.timestamp()),
                    **extra,
                },
            ),
        )

    async def shares(self) -> Decimal:
        position = await self.state.positions_repo.get_position("account-a", MARKET, token_id=TOKEN)
        return Decimal(0) if position is None else position.size_tokens


@asynccontextmanager
async def paper_account() -> AsyncIterator[PaperAccount]:
    with PostgresContainer("postgres:16-alpine") as container:
        dsn = container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")
        pool = await init_pool(dsn, min_size=1, max_size=4)
        try:
            async with pool.acquire() as connection:
                await apply_migrations(connection)
            yield PaperAccount(
                pool,
                load_config(
                    {
                        "database": {"dsn": dsn},
                        "wallet": {
                            "funder_address": FOLLOWER,
                            "polygon_rpc_url": f"https://{ALCHEMY}",
                        },
                        "polymarket": {"rpc_url": f"https://{ALCHEMY}", "enforce_geoblock": False},
                        "detection": {"onchain": {"alchemy_wss_url": f"wss://{ALCHEMY}"}},
                        "execution": {"trading_mode": "paper", "reservations_enabled": True},
                        "copy_trading": {"copy_tasks": {"enabled": True}},
                        # Leave the limits to those of the account.
                        "sizing": {"max_position_pct": 1, "copyable_balance_percent": 100},
                    }
                ),
            )
        finally:
            await shutdown_pool()


async def follow_leader(account: PaperAccount) -> None:
    tasks = account.handle.bundle.tasks
    created = await tasks.create(
        CopyTask(
            task_id="task-a",
            name="Task A",
            leader_wallet=LEADER,
            follower_account="account-a",
            sizing=TaskSizingPolicy(mode="fixed", fixed_amount=Decimal("5")),
            spend=TaskSpendPolicy(max_total=Decimal("50")),
        )
    )
    await tasks.resume("task-a", expected_version=created.version)


@pytest.fixture(autouse=True)
def gamma(monkeypatch, tmp_path) -> list[dict[str, object]]:
    """Answer the question for resolved markets; empty while nothing is resolved."""

    markets: list[dict[str, object]] = []

    async def fetch_data(url: str, *, silent: bool) -> list[dict[str, object]]:
        assert "closed=true" in url and MARKET in url
        return markets

    monkeypatch.setattr("pmcopy.orchestrators.bootstrap.user_state.fetch_data", fetch_data)
    monkeypatch.chdir(tmp_path)
    yield markets
    set_paper_cash(FOLLOWER, None)


async def test_a_paper_buy_survives_a_restart_and_is_sold() -> None:
    async with paper_account() as account:
        async with account.running():
            await follow_leader(account)
            await account.leader("BUY", "20")
        bought = await account.shares()
        assert bought > 0

        async with account.running():
            await account.leader("BUY", "20")
        assert await account.shares() == bought * 2

        async with account.running():
            await account.leader("SELL", "40", _leader_sell_fraction="1")
        assert await account.shares() == 0
        # Bought at up to 0.52 and sold at 0.48 or more: a small loss is left.
        assert Decimal(345) < await get_my_balance(FOLLOWER) < Decimal(350)


async def test_paper_trades_change_the_simulated_cash_only() -> None:
    async with paper_account() as account:
        async with account.running():
            assert await get_my_balance(FOLLOWER) == Decimal(350)
            assert account.state.manual_sync_service is None
            assert account.state.position_drift_service is None
            await follow_leader(account)
            await account.leader("BUY", "20")
        [holding] = await account.state.paper_account.holdings()
        assert holding["asset"] == TOKEN
        assert await get_my_balance(FOLLOWER) == Decimal(350) - holding["currentValue"]


async def test_sells_are_checked_against_the_simulated_holdings() -> None:
    """Without tasks, a copied sell asks for the holdings first. The real wallet has none."""

    async with paper_account() as account:
        async with account.running():
            await follow_leader(account)
            await account.leader("BUY", "20")
        bought = await account.shares()
        assert bought > 0
        for read in (_fetch_live_position_size, _fetch_live_risk_position_size):
            assert await read(account.context, token_id=TOKEN) == bought
            assert await read(account.context, token_id="999") == 0


async def test_a_fill_that_could_not_be_booked_is_booked_later(monkeypatch) -> None:
    async with paper_account() as account:
        async with account.running():
            await follow_leader(account)
            with monkeypatch.context() as broken:
                broken.setattr(
                    FillsRepo,
                    "append_fill_and_apply",
                    AsyncMock(side_effect=ConnectionError("database is away")),
                )
                await account.leader("BUY", "20")
                await account.handle.close()
                await account.worker.step()
            assert await account.shares() == 0

            # Some seconds later.
            account.worker._next_check = 0.0
            execution = account.context.account_execution_state
            execution.reconciliation_service._last_order_poll_at.clear()
            await account.worker.step()

            assert await account.shares() > 0, "no other fill came in"


async def test_the_account_limits_hold_for_tasks() -> None:
    """The market limit is 35, so the eighth copy of 5 dollars does not fit any more."""

    async with paper_account() as account:
        async with account.running():
            await follow_leader(account)
        for _ in range(8):
            async with account.running():
                await account.leader("BUY", "20")
        async with account.pool.acquire() as connection:
            assert await connection.fetchval("SELECT COUNT(*) FROM fills") == 7


async def test_a_sold_fraction_is_cut_to_hundredths_like_on_the_exchange() -> None:
    async with paper_account() as account:
        async with account.running():
            await follow_leader(account)
            await account.leader("BUY", "20")
        bought = await account.shares()
        third = str(Decimal(1) / 3)

        async with account.running():
            await account.leader("SELL", "7", _leader_sell_fraction=third)

        sold = bought - await account.shares()
        assert sold == (bought / 3).quantize(Decimal("0.01"), rounding=ROUND_DOWN) > 0


@pytest.mark.parametrize(("prices", "payout"), [('["1", "0"]', 1), ('["0", "1"]', 0)])
async def test_a_resolved_market_is_paid_out(gamma, prices: str, payout: int) -> None:
    async with paper_account() as account:
        async with account.running():
            await follow_leader(account)
            await account.leader("BUY", "20")
        shares, cash = await account.shares(), await get_my_balance(FOLLOWER)
        market = {
            "conditionId": MARKET,
            "closed": True,
            "clobTokenIds": f'["{TOKEN}", "654321"]',
            "outcomePrices": prices,
        }
        gamma.append(market)
        assert await account.state.paper_account.settle_resolved() == 0, "not final yet"

        market["umaResolutionStatus"] = "resolved"
        assert await account.state.paper_account.settle_resolved() == 1
        assert await account.state.paper_account.settle_resolved() == 0

        assert await account.shares() == 0
        assert await get_my_balance(FOLLOWER) == cash + shares * payout
        assert await account.handle.bundle.risk_lots.list_open("account-a") == ()


@pytest.mark.parametrize("open_part", ["order", "reservation"])
async def test_a_market_is_paid_out_after_its_last_order(gamma, open_part: str) -> None:
    """A payout closes the lots, so an exit that is still to be booked would find none."""

    async with paper_account() as account:
        async with account.running():
            await follow_leader(account)
            await account.leader("BUY", "20")
        gamma.append(
            {
                "conditionId": MARKET,
                "closed": True,
                "clobTokenIds": f'["{TOKEN}", "654321"]',
                "outcomePrices": '["1", "0"]',
                "umaResolutionStatus": "resolved",
            }
        )
        begin, end = {
            "order": (
                """INSERT INTO orders (idempotency_key, user_id, order_id, status, request_json)
                   VALUES ('open', 'account-a', 'open', 'submitted_unconfirmed',
                           jsonb_build_object('token_id', $1::text, 'side', 'SELL'))""",
                "UPDATE orders SET status = 'cancelled' WHERE idempotency_key = 'open' OR $1 = ''",
            ),
            "reservation": (
                """INSERT INTO order_reservations (id, user_id, order_intent_key, condition_id,
                       token_id, side, reason, reserved_usdc, reserved_size, status, created_at,
                       updated_at, expires_at)
                   VALUES ('open', 'account-a', 'open', 'condition-a', $1, 'SELL', 'test', '0', '5',
                           'active', 0, 0, 9999999999)""",
                "UPDATE order_reservations SET status = 'released' WHERE id = 'open' OR $1 = ''",
            ),
        }[open_part]
        await account.pool.execute(begin, TOKEN)
        assert await account.state.paper_account.settle_resolved() == 0
        assert await account.shares() > 0
        await account.pool.execute(end, TOKEN)
        assert await account.state.paper_account.settle_resolved() == 1
        assert await account.shares() == 0


async def test_one_database_is_for_one_mode() -> None:
    identity = CopierAccountId("account-a")
    async with paper_account() as account:
        leases = AccountLeaseManager(pool=account.pool)
        await leases.acquire(identity, mode="paper")
        assert await leases.other_mode_with_fills(identity, mode="live") is None, "no trades yet"
        async with account.running():
            await follow_leader(account)
            await account.leader("BUY", "20")

        assert await leases.other_mode_with_fills(identity, mode="live") == "paper"
        assert await leases.other_mode_with_fills(identity, mode="paper") is None
