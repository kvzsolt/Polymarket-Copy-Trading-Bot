"""Markets of Polymarket's Protocol V2 settle on another exchange, but look the same otherwise."""

from __future__ import annotations

from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest
from eth_account import Account
from eth_account.messages import encode_typed_data

from pmcopy.adapters.polygon.historical_erc1155_balance import Web3HistoricalErc1155BalanceReader
from pmcopy.config.addresses import (
    POLYMARKET_CTF_EXCHANGE_V2_ADDRESS,
    POLYMARKET_EXCHANGE_V3_ADDRESS,
    is_protocol_v2,
    verified_polymarket_exchange_addresses,
)
from pmcopy.integrations.polymarket.ccxt_prediction_client import _load_default_factory
from pmcopy.integrations.polymarket.ccxt_prediction_gateway import CcxtPredictionGateway
from pmcopy.services.onchain_detection import condition_id_resolver
from pmcopy.services.onchain_detection.order_filled_detector import (
    build_user_filtered_log_subscriptions,
    decode_order_filled_log,
)
from tests.test_leader_sell_fraction_adapters import _Contract, _ContractCall

CONDITION = "0x" + "ab" * 31 + "00"
TOKEN = str(int("ab" * 31 + "01", 16))
OWNER = Account.from_key("0x" + "42" * 32)
WALLET = "0x" + "22" * 20

ORDER_TYPES = {
    "Order": [
        {"name": name, "type": kind}
        for name, kind in (
            ("salt", "uint256"),
            ("maker", "address"),
            ("signer", "address"),
            ("tokenId", "uint256"),
            ("makerAmount", "uint256"),
            ("takerAmount", "uint256"),
            ("side", "uint8"),
            ("signatureType", "uint8"),
            ("timestamp", "uint256"),
            ("metadata", "bytes32"),
            ("builder", "bytes32"),
        )
    ],
    "TypedDataSign": [
        {"name": "contents", "type": "Order"},
        {"name": "name", "type": "string"},
        {"name": "version", "type": "string"},
        {"name": "chainId", "type": "uint256"},
        {"name": "verifyingContract", "type": "address"},
        {"name": "salt", "type": "bytes32"},
    ],
}


def test_a_token_shows_which_protocol_its_market_uses() -> None:
    assert is_protocol_v2(CONDITION, TOKEN)
    assert not is_protocol_v2(CONDITION, str(int(TOKEN) + 512))
    assert not is_protocol_v2("", TOKEN)


def test_fills_on_the_new_exchange_are_subscribed_and_decoded() -> None:
    maker, taker = "0x" + "11" * 20, "0x" + "33" * 20
    topics = ("0x" + "0" * 24 + maker[2:],)
    exchanges = verified_polymarket_exchange_addresses()
    subscriptions = build_user_filtered_log_subscriptions(exchanges, topics)
    exchange = POLYMARKET_EXCHANGE_V3_ADDRESS.lower()
    assert all(exchange in subscription[1]["address"] for subscription in subscriptions)

    words = [0, int(TOKEN), 5_000_000, 10_000_000, 0, 0, 0]
    fill = decode_order_filled_log(
        {
            "address": exchange,
            "topics": [
                subscriptions[0][1]["topics"][0][0],
                "0x" + "77" * 32,
                topics[0],
                "0x" + "0" * 24 + taker[2:],
            ],
            "data": "0x" + "".join(f"{word:064x}" for word in words),
            "transactionHash": "0x" + "99" * 32,
            "blockHash": "0x" + "88" * 32,
            "blockNumber": "0x10",
            "logIndex": "0x1",
        }
    )

    assert fill is not None
    assert (fill.exchange, str(fill.token_id)) == (exchange, TOKEN)


@pytest.mark.parametrize(
    ("condition", "exchange", "version"),
    [
        (CONDITION, POLYMARKET_EXCHANGE_V3_ADDRESS, "3"),
        ("0x" + "cd" * 32, POLYMARKET_CTF_EXCHANGE_V2_ADDRESS, "2"),
    ],
)
def test_orders_are_signed_for_the_exchange_that_settles_them(
    condition: str, exchange: str, version: str
) -> None:
    """The signature is checked with another library than the one that made it."""

    polymarket = _load_default_factory()[0]({"privateKey": OWNER.key.hex(), "walletAddress": WALLET})
    CcxtPredictionGateway(polymarket)._choose_exchange(condition, TOKEN)
    order: dict[str, Any] = {
        "salt": "7",
        "maker": WALLET,
        "signer": WALLET,
        "tokenId": TOKEN,
        "makerAmount": "5000000",
        "takerAmount": "10000000",
        "side": 0,
        "signatureType": 3,
        "timestamp": "1798271870000",
        "metadata": "0x" + "00" * 32,
        "builder": "0x" + "00" * 32,
    }

    signature = polymarket.sign_clob_order(order, POLYMARKET_CTF_EXCHANGE_V2_ADDRESS, "2", 3)

    signed = encode_typed_data(
        full_message={
            "types": ORDER_TYPES
            | {
                "EIP712Domain": [
                    {"name": "name", "type": "string"},
                    {"name": "version", "type": "string"},
                    {"name": "chainId", "type": "uint256"},
                    {"name": "verifyingContract", "type": "address"},
                ]
            },
            "primaryType": "TypedDataSign",
            "domain": {
                "name": "Polymarket CTF Exchange",
                "version": version,
                "chainId": 137,
                "verifyingContract": exchange,
            },
            "message": {
                "contents": order,
                "name": "DepositWallet",
                "version": "1",
                "chainId": 137,
                "verifyingContract": WALLET,
                "salt": "0x" + "00" * 32,
            },
        }
    )
    inner = bytes.fromhex(signature[2:])[:65]
    assert Account.recover_message(signed, signature=inner) == OWNER.address
    assert bytes.fromhex(signature[2:])[65:97] == signed.header


@pytest.mark.asyncio
async def test_shares_are_read_from_the_contract_that_holds_them() -> None:
    reader = Web3HistoricalErc1155BalanceReader(
        contract=_Contract(_ContractCall(1_000_000)),
        position_manager=_Contract(_ContractCall(2_000_000)),
    )

    assert await reader.balance_at_block(WALLET, TOKEN, 1) == Decimal(1)
    assert await reader.balance_at_block(WALLET, TOKEN, 1, protocol_v2=True) == Decimal(2)


@pytest.mark.asyncio
async def test_the_market_of_a_token_is_looked_up_once(monkeypatch) -> None:
    fetch = AsyncMock(
        return_value=[
            {
                "conditionId": CONDITION,
                "clobTokenIds": '["1", "2"]',
                "positionIds": [str(int(TOKEN) - 1), TOKEN],
            }
        ]
    )
    monkeypatch.setattr(condition_id_resolver, "fetch_data", fetch)
    resolver = condition_id_resolver.GammaConditionIdResolver()

    assert await resolver.resolve(TOKEN) == CONDITION
    assert await resolver.resolve(TOKEN) == CONDITION
    assert await resolver.resolve(str(int(TOKEN) - 1)) == CONDITION
    assert fetch.await_count == 1
