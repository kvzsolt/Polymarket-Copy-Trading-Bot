"""Canonical Polygon / Polymarket contract addresses (single source of truth).

This module is intentionally **dependency-free** so it can be imported by both
``config.env`` (legacy ``ENV`` surface) and ``config.app_config`` (typed config)
without creating an import cycle — ``app_config`` already imports from ``env``,
so the addresses cannot live in either of those modules without one importing
the other.

If an address ever changes (chain migration, contract upgrade), change it here
and every default — typed config, legacy env, docs-generation, and tests that
import these constants — moves with it.
"""

from __future__ import annotations

# USDC.e (bridged USDC) on Polygon PoS — Polymarket legacy settlement collateral.
POLYGON_USDCE_ADDRESS = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"

# Polymarket pUSD collateral token (CLOB v2 default collateral). Verified
# against docs.polymarket.com/resources/contracts (pUSD — CollateralToken
# proxy). The legacy ``network.usdc_contract_address`` field aliases this
# value for callers that still expect that attribute name.
POLYMARKET_PUSD_ADDRESS = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"

# Polymarket CTF Exchange (V2). Verified against
# docs.polymarket.com/resources/contracts (CTF Exchange).
POLYMARKET_CTF_EXCHANGE_V2_ADDRESS = "0xE111180000d2663C0091e4f400237545B87B996B"

# Polymarket negative-risk CTF Exchange (V2). Verified against
# docs.polymarket.com/resources/contracts (Neg Risk CTF Exchange).
POLYMARKET_NEG_RISK_EXCHANGE_V2_ADDRESS = "0xe2222d279d744050d28e00520010520000310F59"

# Exchange of Polymarket's Protocol V2 markets ("ExchangeV3"), verified against the same page. It
# emits the same OrderFilled event and takes the same orders, signed for domain version "3".
POLYMARKET_EXCHANGE_V3_ADDRESS = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa"

# Holds the outcome shares of Protocol V2 markets, as Conditional Tokens does for the others.
POLYMARKET_POSITION_MANAGER_ADDRESS = "0x006F54F7f9A22e0000CC2AB60031000000ae9fEF"

# Legacy Polymarket CTF Exchange (V1). Excluded by default unless
# PMCOPY__INCLUDE_LEGACY_V1_EXCHANGES=true so we do not pay for legacy traffic.
POLYMARKET_CTF_EXCHANGE_V1_ADDRESS = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E"

# Legacy Polymarket negative-risk CTF Exchange (V1).
POLYMARKET_NEG_RISK_EXCHANGE_V1_ADDRESS = "0xC5d563A36AE78145C45a50134d48A1215220f80a"

POLYMARKET_CONDITIONAL_TOKENS_ADDRESS = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"

ALL_VERIFIED_EXCHANGE_ADDRESSES: frozenset[str] = frozenset(
    {
        POLYMARKET_CTF_EXCHANGE_V2_ADDRESS.lower(),
        POLYMARKET_NEG_RISK_EXCHANGE_V2_ADDRESS.lower(),
        POLYMARKET_EXCHANGE_V3_ADDRESS.lower(),
        POLYMARKET_CTF_EXCHANGE_V1_ADDRESS.lower(),
        POLYMARKET_NEG_RISK_EXCHANGE_V1_ADDRESS.lower(),
    }
)


def is_protocol_v2(condition_id: str, token_id: str) -> bool:
    """Return whether an outcome belongs to a Protocol V2 market.

    Its token id is the condition id with the outcome in the last byte. In the other markets both
    are independent hashes, so sharing the first 31 bytes tells them apart.
    """
    try:
        return int(condition_id, 16) >> 8 == int(token_id) >> 8
    except ValueError:
        return False


def verified_polymarket_exchange_addresses(*, include_legacy_v1: bool = False) -> tuple[str, ...]:
    """Return canonical lowercase verified Polymarket Exchange addresses."""
    if include_legacy_v1:
        return (
            POLYMARKET_CTF_EXCHANGE_V2_ADDRESS.lower(),
            POLYMARKET_NEG_RISK_EXCHANGE_V2_ADDRESS.lower(),
            POLYMARKET_EXCHANGE_V3_ADDRESS.lower(),
            POLYMARKET_CTF_EXCHANGE_V1_ADDRESS.lower(),
            POLYMARKET_NEG_RISK_EXCHANGE_V1_ADDRESS.lower(),
        )
    return (
        POLYMARKET_CTF_EXCHANGE_V2_ADDRESS.lower(),
        POLYMARKET_NEG_RISK_EXCHANGE_V2_ADDRESS.lower(),
        POLYMARKET_EXCHANGE_V3_ADDRESS.lower(),
    )


__all__ = [
    "ALL_VERIFIED_EXCHANGE_ADDRESSES",
    "POLYGON_USDCE_ADDRESS",
    "POLYMARKET_PUSD_ADDRESS",
    "POLYMARKET_CTF_EXCHANGE_V1_ADDRESS",
    "POLYMARKET_CTF_EXCHANGE_V2_ADDRESS",
    "POLYMARKET_NEG_RISK_EXCHANGE_V1_ADDRESS",
    "POLYMARKET_EXCHANGE_V3_ADDRESS",
    "POLYMARKET_NEG_RISK_EXCHANGE_V2_ADDRESS",
    "POLYMARKET_POSITION_MANAGER_ADDRESS",
    "is_protocol_v2",
    "POLYMARKET_CONDITIONAL_TOKENS_ADDRESS",
    "verified_polymarket_exchange_addresses",
]
