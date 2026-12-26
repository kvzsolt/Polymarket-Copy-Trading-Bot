"""The filters of a copy task work on trades that were read from the chain."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from pmcopy.config.trader_config import TraderTaskReactionConfig, TraderTaskSizingConfig
from pmcopy.orchestrators.copy_tasks.v1_event_adapters import (
    CopyTaskRuntimeIngress,
    LeaderEventNormalizer,
)
from pmcopy.services.copy_tasks.domain import CopyTask, TaskMarketFilter, ReactionPolicy
from pmcopy.services.copy_tasks.market_facts import (
    MarketFactsReader,
    market_facts,
    needs_market_facts,
)
from tests.test_onchain_signal_dispatch import _signal

NOW = datetime(2026, 12, 26, tzinfo=UTC)
SIGNAL = _signal()
MARKET = {
    "conditionId": SIGNAL.condition_id,
    "version": "v1",
    "question": "Bitcoin Up or Down - December 26, 3:00AM-3:05AM ET",
    "slug": "btc-updown-5m-1798272000",
    "outcomes": '["Up", "Down"]',
    "clobTokenIds": f'["{SIGNAL.token_id}", "2"]',
    "positionIds": ["3", "4"],
    "tags": [{"label": "Crypto"}, {"label": "Bitcoin"}],
    "liquidityNum": 1200.5,
    "volume24hr": 300,
    "endDate": "2026-12-28T00:00:00Z",
}


def task(**market_filter: object) -> CopyTask:
    return CopyTask(
        task_id="t",
        name="t",
        leader_wallet=SIGNAL.leader_wallet,
        follower_account="f",
        market_filter=TaskMarketFilter(**market_filter),
    )


def test_a_market_is_translated() -> None:
    assert market_facts(MARKET, SIGNAL.token_id, NOW) == {
        "title": MARKET["question"],
        "category": "Crypto,Bitcoin",
        "liquidity": 1200.5,
        "volume24hr": 300,
        "sports_market_type": "",
        "token_symbol": "btc",
        "timeframe": "5m",
        "outcome": "Up",
        "days_until_close": 2.0,
        "market_is_expired": False,
    }
    assert market_facts(MARKET | {"version": "v2"}, "4", NOW)["outcome"] == "Down"
    assert "outcome" not in market_facts(MARKET, "4", NOW)


@pytest.mark.parametrize(
    ("slug", "timeframe"),
    [
        ("eth-updown-15m-1798272000", "15m"),
        ("bitcoin-up-or-down-december-26-2026-3am-et", "1h"),
        ("bitcoin-up-or-down-on-december-26-2026", "24h"),
        ("will-satoshi-move-any-bitcoin-in-2026", ""),
    ],
)
def test_the_timeframe_comes_from_the_address_of_the_market(slug: str, timeframe: str) -> None:
    assert market_facts(MARKET | {"slug": slug}, "", NOW)["timeframe"] == timeframe


def test_only_tasks_with_such_a_filter_cost_a_lookup() -> None:
    assert not needs_market_facts(task())
    assert needs_market_facts(task(exclude_keywords=("nba",)))
    assert not needs_market_facts(task(enabled=False, exclude_keywords=("nba",)))
    yes_only = CopyTask(
        task_id="t",
        name="t",
        leader_wallet=SIGNAL.leader_wallet,
        follower_account="f",
        reaction=ReactionPolicy(copy_side="yes_only"),
    )
    assert needs_market_facts(yes_only)


async def submitted(tasks: list[CopyTask], fetch: AsyncMock) -> list:
    workers = SimpleNamespace(submit_batch=AsyncMock())
    ingress = CopyTaskRuntimeIngress(
        workers=workers,
        normalizer=LeaderEventNormalizer(clock=SimpleNamespace(now=lambda: NOW)),
        active_tasks=AsyncMock(return_value=tasks),
        market_facts=MarketFactsReader(fetch),
    )
    await ingress.submit_onchain(SIGNAL)
    await ingress.submit_onchain(SIGNAL)
    return [call.args[1][0] for call in workers.submit_batch.await_args_list]


@pytest.mark.asyncio
async def test_a_trade_from_the_chain_carries_the_facts_that_a_filter_needs() -> None:
    fetch = AsyncMock(return_value=[MARKET])

    first, _second = await submitted([task(categories=("crypto",))], fetch)

    assert (first.market_title, first.outcome_label) == (MARKET["question"], "Up")
    assert (first.token_symbol, first.market_timeframe) == ("btc", "5m")
    assert fetch.await_count == 1, "remembered for the next trade in this market"


@pytest.mark.asyncio
async def test_no_lookup_without_a_filter_and_no_buy_without_the_facts() -> None:
    unavailable = AsyncMock(side_effect=ConnectionError("gamma is away"))

    assert len(await submitted([task()], unavailable)) == 2
    assert unavailable.await_count == 0
    assert await submitted([task(exclude_keywords=("nba",))], unavailable) == []


@pytest.mark.parametrize(
    "option", ["counter_trade", "copy_merges", "copy_splits", "copy_conversions"]
)
def test_options_without_effect_are_refused(option: str) -> None:
    with pytest.raises(ValidationError, match=f"{option}: true is not supported"):
        TraderTaskReactionConfig(**{option: True})


def test_portfolio_sizing_is_refused() -> None:
    with pytest.raises(ValidationError, match="portfolio_weighted is not supported"):
        TraderTaskSizingConfig(mode="portfolio_weighted")
