//! Native zero-SDK cryptographic signing, ERC-7739 Deposit Wallet wrapping, CREATE2 wallet
//! derivation, L2/Builder HMAC-SHA256, and
//! authority-aware ultra-low-latency order pre-signing.

pub mod create2;
pub mod eip712;
pub mod erc7739;
pub mod hmac;
pub mod presign;
