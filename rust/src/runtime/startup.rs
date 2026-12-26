//! Takes over the trading account at the start, also after a crash.

use std::time::{Duration, Instant};

use sqlx::postgres::PgPool;
use uuid::Uuid;

use crate::error::{BotError, BotResult};
use crate::execution::coordinator::VenueReconciler;
use crate::storage::postgres::locks_and_repos::{AccountOwnerLease, AccountOwnershipRepo};

/// Life of a lease that is not renewed.
pub(crate) const LEASE_SECONDS: i64 = 60;
/// The lease of a crashed run ends within its life; one that is still held then is in use.
const LEASE_WAIT: Duration = Duration::from_secs(75);
/// An order without a result is decided after two minutes and three clean looks.
const ORDER_WAIT: Duration = Duration::from_secs(300);
const PAUSE: Duration = Duration::from_secs(2);

/// Become the only owner of the account, once every order of an earlier run has a result.
///
/// # Errors
/// Returns an error when another instance keeps trading this wallet, when the exchange or the
/// database does not answer, or when an earlier order stays without a result.
pub(crate) async fn take_over_account(
    pool: &PgPool,
    reconciler: &VenueReconciler,
    account_id: Uuid,
    account_revision: i64,
    wallet: &str,
) -> BotResult<AccountOwnerLease> {
    let mut lease = wait_for_lease(pool, account_id, account_revision).await?;
    let started = Instant::now();
    loop {
        let recovered = match reconciler
            .reconcile_pending_orders_for_user(wallet, false)
            .await
        {
            Ok(_) => AccountOwnershipRepo::activate_lease_after_recovery(pool, &lease).await,
            Err(error) => Err(error),
        };
        match recovered {
            Ok(active) => return Ok(active),
            Err(BotError::ReconciliationRequired(_)) if started.elapsed() < ORDER_WAIT => {
                tracing::warn!(
                    waited_seconds = started.elapsed().as_secs(),
                    "an order of the last run has no result yet, asking the exchange again"
                );
                tokio::time::sleep(PAUSE).await;
                lease = AccountOwnershipRepo::renew_lease(pool, &lease, LEASE_SECONDS).await?;
            }
            Err(error) => {
                let _ = AccountOwnershipRepo::release_lease(pool, &lease).await;
                return Err(error);
            }
        }
    }
}

async fn wait_for_lease(
    pool: &PgPool,
    account_id: Uuid,
    account_revision: i64,
) -> BotResult<AccountOwnerLease> {
    let owner = Uuid::new_v4();
    let started = Instant::now();
    let mut announced = false;
    loop {
        match AccountOwnershipRepo::acquire_lease(
            pool,
            account_id,
            account_revision,
            owner,
            LEASE_SECONDS,
        )
        .await
        {
            Err(BotError::Conflict(_)) if started.elapsed() < LEASE_WAIT => {
                if !announced {
                    tracing::warn!(
                        "this wallet belongs to another running bot, or to one that crashed \
                         within the last minute; waiting for it"
                    );
                    announced = true;
                }
                tokio::time::sleep(PAUSE).await;
            }
            result => return result,
        }
    }
}
