"""Facts about a market that the filters of a copy task need and a trade log does not carry."""

from __future__ import annotations

import json
import re
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlencode

from pmcopy.services.copy_tasks.domain import CopySideFilter, CopyTask

_GAMMA_MARKETS_URL = "https://gamma-api.polymarket.com/markets"
_MAX_AGE_SECONDS = 60.0
_MAX_MARKETS = 2048

_COIN_BY_WORD = {
    "bitcoin": "btc",
    "btc": "btc",
    "ethereum": "eth",
    "eth": "eth",
    "solana": "sol",
    "sol": "sol",
    "xrp": "xrp",
    "ripple": "xrp",
    "dogecoin": "doge",
    "doge": "doge",
}
_TIMEFRAME_BY_SLUG = (
    (re.compile(r"-updown-5m-"), "5m"),
    (re.compile(r"-updown-15m-"), "15m"),
    (re.compile(r"-updown-4h-"), "4h"),
    (re.compile(r"-up-or-down-.*-\d{1,2}[ap]m-et$"), "1h"),
    (re.compile(r"-up-or-down-on-"), "24h"),
)


def needs_market_facts(task: CopyTask) -> bool:
    """Return whether this task decides by more than the trade itself."""

    wanted = task.market_filter
    return task.reaction.copy_side is not CopySideFilter.BOTH or (
        wanted.enabled
        and bool(
            wanted.include_keywords
            or wanted.exclude_keywords
            or wanted.categories
            or wanted.tokens
            or wanted.timeframes
            or wanted.min_liquidity_usdc
            or wanted.min_volume_24h_usdc
            or wanted.max_days_until_close
        )
    )


def market_facts(market: Mapping[str, Any], token_id: str, now: datetime) -> dict[str, object]:
    """Translate a Gamma market into the names that a source event uses."""

    tokens = _items(market.get("positionIds" if market.get("version") == "v2" else "clobTokenIds"))
    outcomes = _items(market.get("outcomes"))
    title = str(market.get("question") or "")
    slug = str(market.get("slug") or "")
    labels = [str(tag.get("label") or "") for tag in market.get("tags") or ()]
    labels.append(str(market.get("category") or ""))
    facts: dict[str, object] = {
        "title": title,
        "category": ",".join(label for label in labels if label),
        "liquidity": market.get("liquidityNum") or market.get("liquidity") or 0,
        "volume24hr": market.get("volume24hr") or 0,
        "sports_market_type": market.get("sportsMarketType") or "",
        "token_symbol": next(
            (
                _COIN_BY_WORD[word]
                for word in re.findall(r"[a-z]+", title.lower())
                if word in _COIN_BY_WORD
            ),
            "",
        ),
        "timeframe": next((name for form, name in _TIMEFRAME_BY_SLUG if form.search(slug)), ""),
    }
    if token_id in tokens and len(tokens) == len(outcomes):
        facts["outcome"] = outcomes[tokens.index(token_id)]
    end = str(market.get("endDate") or "")
    if end:
        remaining = datetime.fromisoformat(end) - now
        facts["days_until_close"] = max(0.0, remaining.total_seconds() / 86_400)
        facts["market_is_expired"] = remaining.total_seconds() <= 0
    return facts


def _items(raw: object) -> list[str]:
    value = json.loads(raw) if isinstance(raw, str) and raw else raw
    return [str(item) for item in value] if isinstance(value, list) else []


class MarketFactsReader:
    """Look markets up at Gamma and remember them for a minute."""

    def __init__(self, fetch: Callable[[str], Awaitable[object]]) -> None:
        self._fetch = fetch
        self._known: OrderedDict[str, tuple[float, Mapping[str, Any]]] = OrderedDict()

    async def read(self, condition_id: str, token_id: str) -> dict[str, object] | None:
        """Return the facts, or None when the market cannot be read."""

        known = self._known.get(condition_id)
        if known is None or time.monotonic() - known[0] > _MAX_AGE_SECONDS:
            query = urlencode({"condition_ids": condition_id, "include_tag": "true", "limit": "1"})
            rows = await self._fetch(f"{_GAMMA_MARKETS_URL}?{query}")
            market = rows[0] if isinstance(rows, list) and rows else None
            if not isinstance(market, dict) or market.get("conditionId") != condition_id:
                return None
            known = self._known[condition_id] = (time.monotonic(), market)
            self._known.move_to_end(condition_id)
            while len(self._known) > _MAX_MARKETS:
                self._known.popitem(last=False)
        return market_facts(known[1], token_id, datetime.now(UTC))


__all__ = ["MarketFactsReader", "market_facts", "needs_market_facts"]
