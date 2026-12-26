"""Tests for ``services/strategy_profile/leader_history_loader.py`` (PR3)."""

from __future__ import annotations

import time
from unittest.mock import AsyncMock

import pytest

from pmcopy.integrations.polymarket.history_client import HistoryPage
from pmcopy.services.strategy_profile.leader_history_loader import LeaderHistoryLoader
from pmcopy.services.strategy_profile.strategy_profiler import compute_features


def _mk_activity_rows(n: int) -> list[dict]:
    return [{"id": i, "side": "BUY", "timestamp": 1700000000000 + i} for i in range(n)]


@pytest.mark.asyncio
async def test_loader_empty_wallet_returns_empty() -> None:
    loader = LeaderHistoryLoader()
    history = await loader.load("")
    assert history.wallet == ""
    assert history.activity == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("max_offset", "next_cursor"),
    [(2, "page-3"), (10, "page-2")],
)
async def test_loader_bounds_cursor_walk(
    monkeypatch: pytest.MonkeyPatch, max_offset: int, next_cursor: str
) -> None:
    loader = LeaderHistoryLoader(page_limit=2, max_offset=max_offset, lookback_days=30)
    first_page = _mk_activity_rows(2)
    second_page = [{"id": 2}]
    fetch_activity = AsyncMock(side_effect=[
        HistoryPage(rows=first_page, next_cursor="page-2"),
        HistoryPage(rows=second_page, next_cursor=next_cursor),
    ])
    monkeypatch.setattr(loader._activity_client, "fetch_activity_page", fetch_activity)
    monkeypatch.setattr(loader, "_fetch_json_page", AsyncMock(return_value=HistoryPage(rows=[])))

    history = await loader.load("0xabc")
    assert history.activity == first_page + second_page
    assert [call.kwargs["cursor"] for call in fetch_activity.call_args_list] == [None, "page-2"]


@pytest.mark.asyncio
async def test_fetch_json_page_swallows_aiohttp_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real ``_fetch_json_page`` catches aiohttp.ClientError and returns an empty page."""
    import aiohttp

    loader = LeaderHistoryLoader(page_limit=2, max_offset=2, lookback_days=30)

    class _BoomSession:
        async def __aenter__(self) -> "_BoomSession":
            return self

        async def __aexit__(self, *exc) -> None:
            return None

        def get(self, *args, **kwargs):
            raise aiohttp.ClientError("boom")

    monkeypatch.setattr(aiohttp, "ClientSession", lambda *a, **kw: _BoomSession())
    result = await loader._fetch_json_page("/trades", {"user": "0xabc"})
    assert result == HistoryPage(rows=[])


@pytest.mark.asyncio
async def test_loader_trades_endpoint_empty_response_returns_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When /trades and /closed-positions return empty payloads, the loader
    returns empty lists for those sections (no crash)."""
    loader = LeaderHistoryLoader(page_limit=2, max_offset=2, lookback_days=30)
    monkeypatch.setattr(
        loader._activity_client,
        "fetch_activity_page",
        AsyncMock(return_value=HistoryPage(rows=[])),
    )
    monkeypatch.setattr(loader, "_fetch_json_page", AsyncMock(return_value=HistoryPage(rows=[])))
    history = await loader.load("0xabc")
    assert history.trades == []
    assert history.closed_positions == []
    assert history.activity == []


@pytest.mark.asyncio
async def test_loader_passes_v2_cursors_to_all_endpoints(monkeypatch: pytest.MonkeyPatch) -> None:
    import aiohttp

    requests: list[tuple[str, str | None]] = []
    paths = ("/activity", "/trades", "/positions")

    class _Response:
        status = 200

        def __init__(self, path: str, cursor: str | None) -> None:
            self.path = path
            self.cursor = cursor

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc) -> None:
            pass

        async def text(self) -> str:
            return ""

        async def json(self) -> dict:
            row = {"id": 1 if self.cursor is None else 2}
            if self.path == "/positions" and self.cursor is not None:
                row.update(
                    closed_at=int(time.time()) - 60,
                    realized_pnl="20",
                    total_size="100",
                    avg_price="0.5",
                    current_price="0.99",
                )
            return {
                "data": [row],
                "pagination": {
                    "has_more": self.cursor is None,
                    "next_cursor": "page-2" if self.cursor is None else None,
                },
            }

    class _Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc) -> None:
            pass

        def get(self, url: str, *, params: dict) -> _Response:
            path = url.split("/v2", 1)[1]
            assert "offset" not in params
            if path == "/positions":
                assert params["status"] == "CLOSED"
            cursor = params.get("cursor")
            requests.append((path, cursor))
            return _Response(path, cursor)

    monkeypatch.setattr(aiohttp, "ClientSession", lambda **kwargs: _Session())
    history = await LeaderHistoryLoader(page_limit=2).load("0xabc")

    assert requests == [(path, cursor) for path in paths for cursor in (None, "page-2")]
    assert history.activity == history.trades == [{"id": 1}, {"id": 2}]
    assert [row["id"] for row in history.closed_positions] == [1, 2]
    features = compute_features(history)
    assert features["win_rate_7d"] == 1.0
    assert features["roi_7d"] == pytest.approx(0.4)
    assert features["pnl_30d_usdc"] == 20.0
    assert features["near_max_exit_ratio"] == 1.0
