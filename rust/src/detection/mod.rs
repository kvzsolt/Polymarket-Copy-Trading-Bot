//! Multipath leader trade detection (`OrderFilled` V2 logs, `matchOrders` & Safe `execTransaction`
//! calldata, ERC-1155 prefill inventory proof, Bravado mempool fills, Alchemy/Infura streams,
//! SQLite WAL reorg/dedup journal, and `SourceBarrier` post-commit activation fencing).

pub mod bravado;
pub mod calldata;
pub mod live_streams;
pub mod order_filled;
pub mod positions;
pub mod providers;
pub mod recovery;
pub mod sqlite_state;

pub use live_streams::{
    OnchainDetectionConfig, OnchainDetectionSupervisor, decode_erc1155_balance_shares,
    encode_erc1155_balance_of_calldata,
};
pub use order_filled::OrderFilledSignal;
pub use recovery::{
    DetectionRecoveryCoordinator, GapFenceRecord, RecoveryJob, SqliteRecoveryJournal,
};
