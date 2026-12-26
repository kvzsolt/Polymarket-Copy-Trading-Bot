//! Pinned Polygon (`chainId = 137`) smart contract addresses for Polymarket V2, V3,
//! Deposit Wallets (`signatureType = 3`), CTF, pUSD collateral, and settlement adapters.

use std::str::FromStr;

use crate::error::BotResult;
use crate::math::units::{Bytes32, EvmAddress, TokenId};

pub const POLYGON_CHAIN_ID: u64 = 137;
pub const AMOY_CHAIN_ID: u64 = 80002;

/// Polymarket CLOB v2 native 6-decimal collateral (`pUSD`).
pub const PUSD_ADDRESS: &str = "0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb";

/// Legacy bridged Polygon `USDC.e` (6 decimals).
pub const USDCE_ADDRESS: &str = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174";

/// Native Polygon `USDC` issued by Circle (6 decimals).
pub const USDC_NATIVE_ADDRESS: &str = "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359";

/// Conditional Tokens Framework (`CTF` ERC-1155).
pub const CTF_ADDRESS: &str = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045";

/// Polymarket V2 Position Manager (`ERC-1155`).
pub const POSITION_MANAGER_ADDRESS: &str = "0x006f54f7f9a22e0000cc2ab60031000000ae9fef";

/// Polymarket CTF Exchange V2 (`domain.version = "2"`).
pub const CTF_EXCHANGE_V2_ADDRESS: &str = "0xe111180000d2663c0091e4f400237545b87b996b";

/// Polymarket NegRisk CTF Exchange V2 (`domain.version = "2"`).
pub const NEG_RISK_EXCHANGE_V2_ADDRESS: &str = "0xe2222d279d744050d28e00520010520000310f59";

/// Polymarket Protocol V2 Exchange (`ExchangeV3`, `domain.version = "3"`).
pub const EXCHANGE_V3_ADDRESS: &str = "0xe3333700ca9d93003f00f0f71f8515005f6c00aa";

/// Whether an outcome belongs to a market of Protocol V2.
///
/// Its position id is the condition id with the outcome in the last byte. In a CTF market both
/// are independent hashes, so sharing the first 31 bytes identifies Protocol V2.
#[must_use]
pub fn is_protocol_v2(condition_id: &str, token_id: &TokenId) -> bool {
    match (Bytes32::from_str(condition_id), token_id.to_be_bytes32()) {
        (Ok(condition), Ok(token)) => condition.as_bytes()[..31] == token[..31],
        _ => false,
    }
}

/// Exchange contract and EIP-712 domain version that settle orders of one outcome.
///
/// # Errors
/// Returns an error when a pinned contract address is malformed.
pub fn settlement_exchange(
    condition_id: &str,
    token_id: &TokenId,
    neg_risk: bool,
) -> BotResult<(EvmAddress, &'static str)> {
    let (address, version) = if is_protocol_v2(condition_id, token_id) {
        (EXCHANGE_V3_ADDRESS, "3")
    } else if neg_risk {
        (NEG_RISK_EXCHANGE_V2_ADDRESS, "2")
    } else {
        (CTF_EXCHANGE_V2_ADDRESS, "2")
    };
    Ok((EvmAddress::from_str(address)?, version))
}

/// NegRisk Adapter (`ERC-20` / `ERC-1155` approval target & legacy burn forwarder).
pub const NEG_RISK_ADAPTER_ADDRESS: &str = "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296";

/// USDC.e -> pUSD 1:1 wrapper contract (`PreparationKind::Wrap`).
pub const ONRAMP_WRAPPER_ADDRESS: &str = "0x93070a847efef7f70739046a929d47a521f5b8ee";

/// Polymarket Deposit Wallet (`signatureType = 3`) Factory.
pub const DEPOSIT_WALLET_FACTORY_ADDRESS: &str = "0x00000000000fb5c9adea0298d729a0cb3823cc07";

/// Deposit Wallet UUPS Solady clone implementation.
pub const DEPOSIT_WALLET_IMPL_UUPS_ADDRESS: &str = "0x58ca52ebe0dadfdf531cde7062e76746de4db1eb";

/// Deposit Wallet Beacon Solady clone target.
pub const DEPOSIT_WALLET_BEACON_ADDRESS: &str = "0x7a18edfe055488a3128f01f563e5b479d92ffc3a";

/// Standard CTF Settlement Adapter (`redeemPositions`).
pub const SETTLEMENT_STANDARD_ADDRESS: &str = "0xada100db00ca00073811820692005400218fce1f";

/// Negative-Risk Settlement Adapter (`redeemPositions`).
pub const SETTLEMENT_NEG_RISK_ADDRESS: &str = "0xada2005600dec949baf300f4c6120000bdb6eaab";

#[cfg(test)]
mod tests {
    use super::*;

    /// Identifiers of two open markets, read from the venue on 2026-12-23.
    #[test]
    fn orders_settle_on_the_exchange_of_their_protocol() {
        let v2 = "0x010147a0f34c1ea2fa5859978cdffe7f37000000000000000000000000000000";
        let other = format!("0x{}", "ab".repeat(32));
        for (condition, token, neg_risk, address, version) in [
            (
                v2,
                "454574058852334340052935066107764742693849366728788880957325247845201084416",
                false,
                EXCHANGE_V3_ADDRESS,
                "3",
            ),
            (
                v2,
                "454574058852334340052935066107764742693849366728788880957325247845201084417",
                true,
                EXCHANGE_V3_ADDRESS,
                "3",
            ),
            (&other, "1001", false, CTF_EXCHANGE_V2_ADDRESS, "2"),
            (&other, "1001", true, NEG_RISK_EXCHANGE_V2_ADDRESS, "2"),
        ] {
            let token = TokenId::parse(token).expect("token");
            let (exchange, domain) =
                settlement_exchange(condition, &token, neg_risk).expect("exchange");
            assert_eq!(
                (exchange.to_lower_hex().as_str(), domain),
                (address, version)
            );
        }
        // Paper trading names a market it could not resolve after its token.
        let token = TokenId::parse("1001").expect("token");
        let (exchange, domain) = settlement_exchange("cond:1001", &token, false).expect("paper");
        assert_eq!(
            (exchange.to_lower_hex().as_str(), domain),
            (CTF_EXCHANGE_V2_ADDRESS, "2")
        );
    }
}
