"""A leader sell is copied late rather than never: after a gap, and after a failed attempt."""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from pmcopy.clients.ws.alchemy_multiplex_ws import AlchemyMultiplexWebSocket, SlotSubscription
from pmcopy.clients.ws.missed_logs import missed_logs
from pmcopy.domain.position import Position
from pmcopy.orchestrators.detection.onchain_signal_dispatch import OnchainSignalDispatchAdapter
from pmcopy.services.execution.sell_retries import SellRetries
from pmcopy.services.risk.risk_exit_dispatcher import _risk_exit_signal_id
from tests.test_alchemy_only_detection import _FakeConnectContext, _FakeDuplexWs
from tests.test_onchain_signal_dispatch import _signal


def mined(block: int, index: int) -> dict[str, Any]:
    return {"blockNumber": hex(block), "logIndex": hex(index)}


class Chain:
    """A node with a few logs and the block limit of a free plan."""

    def __init__(self, *logs: dict[str, Any], head: int = 1000, refuse: int = 0) -> None:
        self.logs, self.head, self.refuse = logs, head, refuse
        self.ranges: list[tuple[int, int]] = []

    async def __call__(self, method: str, params: list[Any]) -> Any:
        if method == "eth_blockNumber":
            return hex(self.head)
        if self.refuse:
            self.refuse -= 1
            raise RuntimeError("429 compute units per second exceeded")
        first, last = int(params[0]["fromBlock"], 16), int(params[0]["toBlock"], 16)
        assert last - first < 10
        self.ranges.append((first, last))
        return [log for log in self.logs if first <= int(log["blockNumber"], 16) <= last]


@pytest.mark.asyncio
async def test_missed_logs_cover_the_whole_gap_once_and_in_order() -> None:
    chain = Chain(mined(990, 4), mined(972, 9), mined(990, 1), mined(900, 0), refuse=1)

    logs = await missed_logs(chain, [{"topics": ["a"]}, {"topics": ["b"]}], 41, pause_seconds=0)

    assert logs == [mined(972, 9), mined(990, 1), mined(990, 4)]
    assert sorted(set(chain.ranges)) == [(971, 980), (981, 990), (991, 1000)]


@pytest.mark.asyncio
async def test_a_very_long_gap_is_reported_and_only_its_end_is_read(caplog) -> None:
    chain = Chain(head=100_000)

    await missed_logs(chain, [{}], 86_400, pause_seconds=0)

    assert chain.ranges[0][0] == 100_000 - 1200 + 1
    assert "leader_trades_missed" in caplog.text


class LoggingWs(_FakeDuplexWs):
    """Answers the two queries of the catch-up as well."""

    def __init__(self, chain: Chain) -> None:
        super().__init__()
        self._chain = chain

    async def send(self, data: str | bytes) -> None:
        payload = json.loads(data)
        if payload["method"] in {"eth_blockNumber", "eth_getLogs"}:
            result = await self._chain(payload["method"], payload["params"])
            await self.push_raw(json.dumps({"id": payload["id"], "result": result}))
        else:
            await super().send(data)


async def stream(chain: Chain, *, missed_seconds: float, connections: int) -> list[int]:
    """Run the stream client over that many connections, each with one live trade at its end."""

    sockets = [LoggingWs(chain) for _ in range(connections)]
    opened = [asyncio.Event() for _ in sockets]
    received: list[int] = []
    arrivals: asyncio.Queue[int] = asyncio.Queue()

    def connect(_url: str) -> _FakeConnectContext:
        number = sum(event.is_set() for event in opened)
        opened[number].set()
        return _FakeConnectContext(sockets[number], None)

    async def on_log(log: dict[str, Any]) -> None:
        assert "_source_receipt" in log
        await arrivals.put(int(log["blockNumber"], 16))

    client = AlchemyMultiplexWebSocket(
        ws_url="wss://polygon.example/key", connect_factory=connect, reconnect_min_delay=0.05
    )
    await client.start(
        {"logs_maker": SlotSubscription(["logs", {"topics": ["x"]}], on_log)},
        missed_seconds=missed_seconds,
    )
    try:
        for number, socket in enumerate(sockets):
            async with asyncio.timeout(5):
                await opened[number].wait()
                await client.wait_until_subscribed()
                await socket.push_subscription_event("0xsub1", mined(1001 + number, 0))
                while 1001 + number not in received:
                    received.append(await arrivals.get())
            await socket.close()
    finally:
        await client.stop()
    return received


@pytest.mark.asyncio
async def test_trades_during_an_interruption_arrive_before_the_live_ones() -> None:
    received = await stream(Chain(mined(995, 0)), missed_seconds=0, connections=2)

    assert received == [1001, 995, 1002]


@pytest.mark.asyncio
async def test_trades_since_the_last_run_are_looked_up_at_the_start() -> None:
    received = await stream(Chain(mined(995, 0)), missed_seconds=30, connections=1)

    assert received == [995, 1001]


@pytest.mark.asyncio
async def test_a_live_trade_during_the_subscription_waits_for_the_missed_ones() -> None:
    """The first of two subscriptions already delivers while the second one is being made."""

    class SlowSecondSubscription(LoggingWs):
        async def send(self, data: str | bytes) -> None:
            second = json.loads(data)["method"] == "eth_subscribe" and self._next_sub_num == 1
            if second:
                await self.push_subscription_event("0xsub1", mined(1001, 0))
                await asyncio.sleep(0.05)
            await super().send(data)

    socket = SlowSecondSubscription(Chain(mined(995, 0)))
    received: list[int] = []
    both = asyncio.Event()

    async def on_log(log: dict[str, Any]) -> None:
        received.append(int(log["blockNumber"], 16))
        if {995, 1001} <= set(received):
            both.set()

    client = AlchemyMultiplexWebSocket(
        ws_url="wss://polygon.example/key",
        connect_factory=lambda _url: _FakeConnectContext(socket, None),
    )
    slots = {
        name: SlotSubscription(["logs", {"topics": [name]}], on_log) for name in ("maker", "taker")
    }
    await client.start(slots, missed_seconds=30)
    try:
        async with asyncio.timeout(5):
            await both.wait()
    finally:
        await client.stop()

    assert received.index(995) < received.index(1001)


@pytest.mark.asyncio
async def test_a_first_start_asks_for_nothing() -> None:
    chain = Chain(mined(995, 0))

    assert await stream(chain, missed_seconds=0, connections=1) == [1001]
    assert chain.ranges == []


@pytest.mark.asyncio
async def test_retries_stop_when_the_sell_is_done_and_report_giving_up(caplog) -> None:
    retries = SellRetries(delays=(0, 0, 0))
    second_works = AsyncMock(side_effect=[False, True])
    never_works = AsyncMock(side_effect=[ConnectionError("away"), False, False])

    retries.schedule("a", second_works)
    retries.schedule("a", never_works)
    assert never_works.await_count == 0, "the same sell is only repeated once at a time"
    retries.schedule("b", never_works)
    await asyncio.gather(*retries._tasks.values())

    assert second_works.await_count == 2
    assert never_works.await_count == 3
    assert "copied_sell_given_up | sell=b attempts=4" in caplog.text
    assert "sell=a attempts" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(("side", "expected_calls"), [("SELL", 2), ("BUY", 1)])
async def test_an_open_sell_is_dispatched_again(side: str, expected_calls: int) -> None:
    from dataclasses import replace

    statuses = iter(["retryable_failed", "executed"])
    execute = AsyncMock(return_value=[SimpleNamespace(status="failed", reason="", order_id=None)])
    repo = SimpleNamespace(
        get_processed_trade=AsyncMock(side_effect=lambda _key: {"status": next(statuses)}),
        try_claim_processed_trade=AsyncMock(return_value=True),
        release_cross_source_claim=AsyncMock(),
    )
    context = SimpleNamespace(user_id="u1", orders_repo=repo)
    signal = replace(_signal(), side=side)
    adapter = OnchainSignalDispatchAdapter(
        contexts_by_leader={signal.leader_wallet: [context]},
        v1_runtime=None,
        execute_trades=execute,
    )
    adapter._sell_retries = SellRetries(delays=(0,))

    await adapter(signal)
    await asyncio.gather(*adapter._sell_retries._tasks.values())

    assert execute.await_count == expected_calls


def test_exit_ids_of_two_positions_differ_within_the_stored_length() -> None:
    position = Position("u", "0x" + "c" * 64, "7" * 77, None, Decimal(1), Decimal("0.5"))

    def exit_id(entry_time: float) -> str:
        tracked = SimpleNamespace(get_position=lambda *_key: SimpleNamespace(entry_time=entry_time))
        return _risk_exit_signal_id(position, reason="near_max_full_exit", position_manager=tracked)

    first, second = exit_id(1_700_000_000.25), exit_id(1_700_000_500.25)

    assert first[:160] != second[:160]
    assert len(f"{first}#12") <= 160


@pytest.mark.asyncio
async def test_a_node_that_cannot_be_reached_at_the_start_is_not_flooded() -> None:
    attempts = 0

    def connect(_url: str) -> Any:
        nonlocal attempts
        attempts += 1
        raise OSError("no route to host")

    client = AlchemyMultiplexWebSocket(
        ws_url="wss://polygon.example/key", connect_factory=connect, reconnect_min_delay=0.1
    )
    await client.start({"logs_maker": SlotSubscription(["logs", {"topics": ["x"]}], AsyncMock())})
    await asyncio.sleep(0.25)
    await client.stop()

    assert 2 <= attempts <= 3
