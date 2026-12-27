#!/usr/bin/env python3
"""Time each step between a leader trade and the signed order, without the network.

The steps are those of ``cargo bench`` in the Rust version, on the same kind of trade::

    pip install .                       # or: PYTHONPATH=src
    python scripts/bench_hotpath.py
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal

from pmcopy.cache.market_state_store import MarketStateStore
from pmcopy.clients.ws.market_ws import MarketWebSocket
from pmcopy.integrations.polymarket.ccxt_prediction_client import _load_default_factory
from pmcopy.services.copy_sizing_v5.domain import CopySizingRequest
from pmcopy.services.copy_sizing_v5.policy import CopySizingPolicy
from pmcopy.services.copy_tasks.admission import CopyTaskAdmissionEngine
from pmcopy.services.copy_tasks.domain import (
    CopyTask,
    SourceTrade,
    TaskAdmissionContext,
    TaskPricePolicy,
    TaskTriggerPolicy,
)
from pmcopy.services.copy_tasks.entry_price import CopyTaskEntryPriceService
from pmcopy.services.copy_tasks.monitoring import CopyMonitoringModePolicy
from pmcopy.services.copy_tasks.reaction import CopyReactionEngine
from pmcopy.services.copy_tasks.reentry_lock import (
    InMemoryMarketReentryLockRepository,
    MarketReentryLockService,
)
from pmcopy.services.copy_tasks.runtime import CopyTaskRuntimeCoordinator
from pmcopy.services.copy_tasks.sizing import CopyTaskSizingService
from pmcopy.services.onchain_detection.order_filled_detector import (
    ORDER_FILLED_TOPIC0,
    build_signal_from_log,
    decode_order_filled_log,
)
from pmcopy.utils import json_codec
from pmcopy.utils.event_loop import new_event_loop

TOKEN = "71321045679252212594626385532706912750332728571942532289631379312455583992563"
LEADER = "0x" + "77" * 20
WALLET = "0x" + "22" * 20
MARKET = "0x" + "11" * 32
# The public test key of the Hardhat and Anvil development chains.
TEST_KEY = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"


def report(name: str, step: Callable[[], object], *, rounds: int = 3000) -> None:
    """Print the spread of one step in microseconds, after a warm-up."""

    for _ in range(300):
        step()
    samples = []
    for _ in range(rounds):
        started = time.perf_counter_ns()
        step()
        samples.append(time.perf_counter_ns() - started)
    samples.sort()
    p50, p99 = (samples[round((rounds - 1) * share)] / 1000 for share in (0.5, 0.99))
    print(f"{name:42} p50 {p50:9.1f} us   p99 {p99:9.1f} us")


def leader_trade() -> Callable[[], object]:
    """Read a leader trade from the message of the chain node."""

    words = [0, int(TOKEN), 25_000_000, 50_000_000, 100_000, 0, 0]
    message = json.dumps(
        {
            "jsonrpc": "2.0",
            "method": "eth_subscription",
            "params": {
                "subscription": "0x1",
                "result": {
                    "address": "0xE111180000d2663C0091e4f400237545B87B996B",
                    "topics": [
                        "0x" + ORDER_FILLED_TOPIC0.hex(),
                        "0x" + "ab" * 32,
                        "0x" + LEADER[2:].rjust(64, "0"),
                        "0x" + "88" * 20,
                    ],
                    "data": "0x" + "".join(f"{word:064x}" for word in words),
                    "transactionHash": "0x" + "cd" * 32,
                    "blockNumber": "0x3b9aca0",
                    "blockHash": "0x" + "ef" * 32,
                    "logIndex": "0x5",
                },
            },
        }
    )
    message = message.replace('"0x' + "88" * 20 + '"', '"0x' + ("88" * 20).rjust(64, "0") + '"')

    def step() -> object:
        log = decode_order_filled_log(json_codec.loads(message)["params"]["result"])
        assert log is not None
        signal = build_signal_from_log(log, {LEADER}, event_ts=1_765_022_400)
        assert signal is not None
        return signal

    return step


def price_update() -> Callable[[], object]:
    """Apply a price change to an order book and read the new quote."""

    store = MarketStateStore()
    stream = MarketWebSocket(store)
    stream._handle_message(
        json.dumps(
            {
                "event_type": "book",
                "asset_id": TOKEN,
                "market": MARKET,
                "timestamp": "1765022400000",
                "bids": [{"price": f"0.{49 - i:02d}", "size": "250.5"} for i in range(10)],
                "asks": [{"price": f"0.{50 + i:02d}", "size": "300.0"} for i in range(10)],
            }
        )
    )
    change = json.dumps(
        {
            "event_type": "price_change",
            "market": MARKET,
            "timestamp": "1765022400100",
            "price_changes": [
                {
                    "asset_id": TOKEN,
                    "price": "0.50",
                    "size": "425.25",
                    "side": "SELL",
                    "best_bid": "0.49",
                    "best_ask": "0.50",
                }
            ],
        }
    )

    def step() -> object:
        stream._handle_message(change)
        quote = store.get_quote(TOKEN)
        assert quote is not None and quote.best_ask == Decimal("0.50")
        return quote

    return step


def decision(loop: asyncio.AbstractEventLoop) -> Callable[[], object]:
    """Check a leader trade against the settings of its trader and size the copy."""

    coordinator = CopyTaskRuntimeCoordinator(
        locks=MarketReentryLockService(InMemoryMarketReentryLockRepository()),
        monitoring=CopyMonitoringModePolicy(),
        admission=CopyTaskAdmissionEngine(),
        reactions=CopyReactionEngine(),
        entry_prices=CopyTaskEntryPriceService(),
        sizing=CopyTaskSizingService(base_policy=CopySizingPolicy()),
    )
    task = CopyTask(
        task_id="bench-task-1",
        name="Bench",
        leader_wallet=LEADER,
        follower_account=WALLET,
        trigger=TaskTriggerPolicy(
            enabled=True, min_notional=Decimal(5), max_notional=Decimal(5000)
        ),
        price=TaskPricePolicy(enabled=True, min_price=Decimal("0.15"), max_price=Decimal("0.85")),
    )
    trade = SourceTrade(
        leader_wallet=LEADER,
        market_id=MARKET,
        outcome_label="YES",
        action="BUY",
        price=Decimal("0.50"),
        shares=Decimal(500),
        notional=Decimal(250),
    )
    context = TaskAdmissionContext(
        now=datetime(2026, 12, 6, 12, tzinfo=UTC),
        action="BUY",
        outcome_label="YES",
        leader_trade_notional=Decimal(250),
        leader_price=Decimal("0.50"),
        market_id=MARKET,
        market_title="Will BTC hit 120k?",
        category="Politics",
        days_until_close=Decimal(10),
        task_total_spend=Decimal(0),
        task_daily_spend=Decimal(0),
        task_market_spend=Decimal(0),
        task_has_entered_market=False,
        global_market_has_entry=False,
        market_liquidity_usdc=Decimal(100_000),
        market_volume_24h_usdc=Decimal(50_000),
    )
    sizing = CopySizingRequest(
        leader_wallet=LEADER,
        leader_trade_notional=Decimal(250),
        follower_pusd_balance=Decimal(1000),
        leader_pusd_balance=Decimal(5000),
    )

    async def decide() -> object:
        result = await coordinator.process(
            task=task,
            source_trade=trade,
            admission_context=context,
            sizing_request=sizing,
            downstream=lambda envelope: envelope,
        )
        assert result.allowed, result.reason
        return result

    return lambda: loop.run_until_complete(decide())


def order() -> tuple[Callable[[], object], Callable[[], object]]:
    """Build and sign an order, then its request with the login headers."""

    factory, _version = _load_default_factory()
    exchange = factory(
        {
            "apiKey": "bench-key",
            "secret": "YmVuY2gtc2VjcmV0LWJlbmNoLXNlY3JldC1iZW5jaC0=",
            "password": "bench-passphrase",
            "privateKey": TEST_KEY,
            "walletAddress": WALLET,
        }
    )
    outcome = {"outcomeId": TOKEN, "precision": {"price": 0.01}, "negRisk": False}
    exchange.outcome = lambda _symbol: outcome
    params = {"orderType": "FAK", "tickSize": "0.01", "negRisk": False, "cost": "8"}

    def sign() -> dict[str, object]:
        built = exchange.build_clob_order_body(TOKEN, "market", "buy", "8", 0.51, dict(params))
        body: dict[str, object] = built["body"]
        return body

    signed = sign()
    return sign, lambda: exchange.sign("order", ["clob", "private"], "POST", signed)


def main() -> None:
    loop = new_event_loop()
    print(f"Python {sys.version.split()[0]}")
    sign, request = order()
    report("read a leader trade", leader_trade())
    report("apply a price change, read the quote", price_update())
    report("decide and size the copy", decision(loop))
    report("build and sign the order", sign, rounds=1000)
    report("request body and login headers", request)
    loop.close()


if __name__ == "__main__":
    main()
