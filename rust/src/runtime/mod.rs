//! Production `BotRuntimeEngine` orchestrating all native Rust background supervisors,
//! WebSockets, on-chain trade detection, 10-stage copy policy evaluation, single-attempt
//! `ExecutionCoordinator` dispatch, protective-exit monitoring, venue reconciliation,
//! and the `:9102` health and metrics server.

pub mod background;
mod protection;
pub mod settlement;
mod startup;
pub mod trader_tasks;

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::PgPool;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::adapters::polymarket::clob::{ClobL2Session, PolymarketClobClient};
use crate::adapters::polymarket::data::PolymarketDataClient;
use crate::adapters::polymarket::gamma::PolymarketGammaClient;
use crate::adapters::polymarket::gateway::{ClobGateway, DirectClobGateway, PaperExecutionGateway};
use crate::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketOrigins, RequestBudget,
};
use crate::adapters::polymarket::ws_clients::{
    DEFAULT_MARKET_WS_URL, DEFAULT_USER_WS_URL, UserOrderEventKind, UserOrderWsEvent,
    run_user_ws_supervisor_dynamic,
};
use crate::config::AppConfig;
use crate::detection::bravado::BravadoFeedConfig;
use crate::detection::live_streams::{OnchainDetectionConfig, OnchainDetectionSupervisor};
use crate::detection::order_filled::{
    DetectionConfidence, LeaderSellScopeGuard, OrderFilledSignal,
};
use crate::detection::positions::PositionOrder;
use crate::detection::sqlite_state::SqliteDetectionState;
use crate::domain::contracts::POLYGON_CHAIN_ID;
use crate::domain::fees::FeeReservationEngine;
use crate::domain::flash_feed::FlashFeedHealth;
use crate::domain::orders::{IntentReason, VenueOrderType};
use crate::domain::secrets::ClobOwnerCredentials;
use crate::enrichment::{
    EnrichedEventFields, GammaMarketMetadataReader, LeaderCollateralPort, RpcPusdCollateralReader,
    SourceEventEnricher,
};
use crate::error::{BotError, BotResult};
use crate::execution::coordinator::{
    CASH_UNCERTAIN, CopyOrderExecutionOutcome, CopyOrderExecutionRequest, ExecutionCoordinator,
    ExecutionSignerMode, VenueReconciler,
};
use crate::execution::{IntentRegistry, PositionScope};
use crate::market_data::service::{MarketDataService, SubscriptionReconciler};
use crate::market_data::store::MarketStateStore;
use crate::math::units::{Bytes32, EvmAddress, OrderSide};
use crate::policy::domain::{
    CopyTask, CopyTaskStatus, SourceTrade, TaskAdmissionContext, TaskDetectionMode, TaskRunMode,
    TaskSizingMode,
};
use crate::policy::runtime::{CopyTaskRuntimeCoordinator, ExecutableQuote};
use crate::policy::sizing_v5::CopySizingRequest;
use crate::risk::{
    AccountCapPolicy, AccountLossPolicy, AccountRiskAdmission, SubmissionPurpose,
    TradingPermissionService,
};
use crate::runtime::background::{
    ManualSyncService, check_fak_partial_fills_once, refresh_account_cash_observation_once,
    warm_presign_pool_once,
};
use crate::runtime::protection::{ExitMonitor, release_expired_reservations};
use crate::runtime::settlement::settle_resolved_positions;
use crate::runtime::startup::take_over_account;
use crate::signing::eip712::LocalEoaSigner;
use crate::signing::presign::PreSignPool;
use crate::storage::postgres::claim_trading_mode;
use crate::storage::postgres::extended_repos::{ExtendedCopyTaskRepo, StaleLocksRepo};
use crate::storage::postgres::locks_and_repos::{
    AccountOwnerLease, AccountOwnershipRepo, CopyTaskRepo, OrdersAndFillsRepo, ReservationsRepo,
    TradingControlRepo,
};
use crate::storage::postgres::position_ledger::PositionLedger;
use crate::storage::postgres::risk_repos::{ReentryLocksRepo, SettledCash};
use crate::telemetry::{ReadinessTracker, TelemetryEventType, TelemetryHub, build_health_router};

/// How often the venue is told to read the wallet's on-chain allowance again.
const ALLOWANCE_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
/// How often held markets are checked for a result.
const SETTLEMENT_INTERVAL: Duration = Duration::from_secs(60);
/// Failed balance reads in a row after which the bot reports the venue API as down.
const CASH_READ_FAILURES: u32 = 3;

async fn refresh_collateral_allowance(gateway: &dyn ClobGateway) {
    if let Err(error) = gateway
        .refresh_collateral_balance(Utc::now().timestamp())
        .await
    {
        tracing::warn!(%error, "collateral_allowance_refresh_failed");
    }
}

/// Build `PolymarketOrigins` from `AppConfig` overrides with safe canonical defaults.
#[must_use]
pub fn build_polymarket_origins(cfg: &AppConfig) -> PolymarketOrigins {
    let mut origins = PolymarketOrigins::default();
    let clob = cfg.str_at(&["polymarket", "clob_url"]);
    if !clob.is_empty() {
        origins.clob = clob;
    }
    let gamma = cfg.str_at(&["polymarket", "gamma_url"]);
    if !gamma.is_empty() {
        origins.gamma = gamma;
    }
    let data = cfg.str_at(&["polymarket", "data_url"]);
    if !data.is_empty() {
        origins.data = data;
    }
    let relayer = cfg.str_at(&["polymarket", "relayer_url"]);
    if !relayer.is_empty() {
        origins.relayer = relayer;
    }
    let geoblock = cfg.str_at(&["polymarket", "geoblock_url"]);
    if !geoblock.is_empty() {
        origins.geoblock_url = geoblock;
    }
    origins
}

/// Build shared `PolymarketHttpTransport` from `AppConfig`.
pub fn build_polymarket_transport(cfg: &AppConfig) -> BotResult<PolymarketHttpTransport> {
    let origins = build_polymarket_origins(cfg);
    PolymarketHttpTransport::new(origins, RequestBudget::default())
}

/// Resolve optional authenticated CLOB L2 session from `AppConfig`.
#[must_use]
pub fn build_l2_session(cfg: &AppConfig) -> Option<ClobL2Session> {
    let api_key = cfg.str_at(&["wallet", "clob_api_key"]);
    let api_secret = cfg.str_at(&["wallet", "clob_api_secret"]);
    let api_passphrase = cfg.str_at(&["wallet", "clob_api_passphrase"]);
    if api_key.is_empty() || api_secret.is_empty() || api_passphrase.is_empty() {
        return None;
    }
    let creds = ClobOwnerCredentials::new(api_key, api_secret, api_passphrase).ok()?;

    let owner_str = cfg.str_at(&["wallet", "owner_address"]);
    let owner_address = if !owner_str.is_empty() {
        EvmAddress::from_str(&owner_str).ok()?
    } else {
        let pk = cfg.str_at(&["wallet", "private_key"]);
        if pk.is_empty() {
            return None;
        }
        LocalEoaSigner::from_hex_private_key(&pk).ok()?.address()
    };

    Some(ClobL2Session {
        owner_address,
        credentials: creds,
    })
}

/// API credentials of the venue: from the settings, or derived from the key of a live bot.
///
/// # Errors
/// Returns an error when the venue gives a live bot no credentials.
pub async fn obtain_l2_session(
    cfg: &AppConfig,
    transport: &PolymarketHttpTransport,
    signer_mode: &ExecutionSignerMode,
) -> BotResult<Option<ClobL2Session>> {
    let configured = build_l2_session(cfg);
    let ExecutionSignerMode::Local(signer) = signer_mode else {
        return Ok(configured);
    };
    if configured.is_some() {
        return Ok(configured);
    }
    let venue = PolymarketClobClient::new(transport.clone(), None);
    let now = Utc::now().timestamp();
    let existing = venue
        .obtain_l2_credentials_local(signer, POLYGON_CHAIN_ID, now, 0, false)
        .await;
    let credentials = match existing {
        Ok(credentials) => credentials,
        // This wallet has no API key yet, so create the first one.
        Err(_) => venue
            .obtain_l2_credentials_local(signer, POLYGON_CHAIN_ID, now, 0, true)
            .await
            .map_err(|error| {
                BotError::CredentialUnavailable(format!(
                    "Polymarket gave no API credentials for the wallet: {error}"
                ))
            })?,
    };
    Ok(Some(ClobL2Session {
        owner_address: signer.address(),
        credentials,
    }))
}

/// Active running handle returned by `BotRuntimeEngine::start`.
pub struct BotRuntimeHandle {
    pub readiness: Arc<ReadinessTracker>,
    pub telemetry: Arc<TelemetryHub>,
    pub permissions: Arc<TradingPermissionService>,
    pub market_store: Arc<MarketStateStore>,
    pub paper_gateway: Option<Arc<PaperExecutionGateway>>,
    pub signal_tx: mpsc::Sender<OrderFilledSignal>,
    /// State of the pending-fill feed that Flash tasks depend on.
    pub flash_feed: Arc<FlashFeedHealth>,
    /// Order of the leader fills and the settlements that failed.
    pub positions: PositionOrder,
    pub reconcile_notify: Arc<Notify>,
    pub metrics_local_addr: Option<SocketAddr>,
    shutdown_tx: watch::Sender<bool>,
    pool: PgPool,
    held_lease: Arc<Mutex<Option<AccountOwnerLease>>>,
    worker_handles: Vec<JoinHandle<()>>,
    server_handles: Vec<JoinHandle<()>>,
}

impl BotRuntimeHandle {
    /// Trigger graceful shutdown across all runtime workers and release the held owner lease.
    pub async fn shutdown(self) -> BotResult<()> {
        let _ = self.shutdown_tx.send(true);
        self.reconcile_notify.notify_waiters();

        for srv in self.server_handles {
            srv.abort();
        }
        for mut worker in self.worker_handles {
            if tokio::time::timeout(Duration::from_secs(3), &mut worker)
                .await
                .is_err()
            {
                worker.abort();
            }
        }

        let lease_opt = self.held_lease.lock().take();
        if let Some(ref lease) = lease_opt {
            let _ = AccountOwnershipRepo::release_lease(&self.pool, lease).await;
        }
        self.readiness.set_operational_state("stopped");
        Ok(())
    }
}

/// Full native Rust bot runtime orchestrator (`pmcopy run`).
pub struct BotRuntimeEngine {
    cfg: AppConfig,
    pool: Arc<PgPool>,
    readiness: Arc<ReadinessTracker>,
    telemetry: Arc<TelemetryHub>,
    permissions: Arc<TradingPermissionService>,
    presign_pool: Arc<PreSignPool>,
    intent_registry: Arc<IntentRegistry>,
    market_store: Arc<MarketStateStore>,
    market_service: Arc<MarketDataService>,
    gateway: Arc<dyn ClobGateway>,
    paper_gateway: Option<Arc<PaperExecutionGateway>>,
    clob_client: Arc<PolymarketClobClient>,
    data_client: Arc<PolymarketDataClient>,
    gamma_client: Arc<PolymarketGammaClient>,
    l2_session: Option<ClobL2Session>,
    execution_coordinator: Arc<ExecutionCoordinator>,
    venue_reconciler: Arc<VenueReconciler>,
    policy_coordinator: Arc<CopyTaskRuntimeCoordinator>,
    event_enricher: Arc<SourceEventEnricher>,
    held_lease: Arc<Mutex<Option<AccountOwnerLease>>>,
    default_funder: Option<EvmAddress>,
    default_owner: Option<EvmAddress>,
    local_signer_for_warmer: Option<Arc<LocalEoaSigner>>,
    geoblocked: Arc<AtomicBool>,
}

impl BotRuntimeEngine {
    /// Build and initialize all runtime dependencies, rehydrating durable state from PostgreSQL.
    pub async fn build(cfg: AppConfig, pool: PgPool) -> BotResult<Self> {
        let mode = cfg.trading_mode();
        let is_live = mode == "live";
        claim_trading_mode(&pool, &mode).await?;
        let readiness = Arc::new(ReadinessTracker::new_booting(&mode));
        readiness.set_flag("db_ok", true);

        let telemetry = Arc::new(TelemetryHub::default());
        let transport = build_polymarket_transport(&cfg)?;
        let data_client = Arc::new(PolymarketDataClient::new(transport.clone()));
        let gamma_client = Arc::new(PolymarketGammaClient::new(transport.clone()));

        let now_ms = u64::try_from(Utc::now().timestamp_millis().max(0)).unwrap_or(1);
        let presign_pool = Arc::new(PreSignPool::new(8, 512, now_ms));
        // Wire `PreSignPool` directly into `MarketStateStore` so `tick_size_change` & `market_resolved`
        // immediately invalidate pre-signed candidates!
        let market_store = Arc::new(MarketStateStore::new(4096, Some(Arc::clone(&presign_pool))));

        let (signer_mode, default_owner, local_signer_for_warmer) =
            build_execution_signer_mode(&cfg, &mode)?;
        let default_funder = {
            let raw = cfg.str_at(&["wallet", "funder_address"]);
            if raw.is_empty() {
                None
            } else {
                EvmAddress::from_str(&raw).ok()
            }
        };

        let l2_session = obtain_l2_session(&cfg, &transport, &signer_mode).await?;

        let clob_client = Arc::new(PolymarketClobClient::new(
            transport.clone(),
            l2_session.clone(),
        ));

        // Verify geoblock compliance on live startup when `polymarket.enforce_geoblock` is true.
        // Fail closed (start `geoblocked = true`) until the compliance endpoint explicitly returns
        // `blocked = false`; a supervised periodic refresh worker recovers safely from transient outages.
        let geoblocked = Arc::new(AtomicBool::new(is_live && cfg.enforce_geoblock()));
        if is_live && cfg.enforce_geoblock() {
            match clob_client.is_geoblocked().await {
                Ok(true) => {
                    tracing::error!("geoblock_check_blocked_live_entries");
                    geoblocked.store(true, Ordering::Release);
                }
                Ok(false) => {
                    geoblocked.store(false, Ordering::Release);
                }
                Err(err) => {
                    tracing::error!(error = %err, "geoblock_check_unavailable_fail_closed");
                    geoblocked.store(true, Ordering::Release);
                }
            }
        }

        let (gateway, paper_gateway): (Arc<dyn ClobGateway>, Option<Arc<PaperExecutionGateway>>) =
            if is_live {
                let direct = Arc::new(DirectClobGateway::new((*clob_client).clone()));
                if clob_client.get_server_time().await.is_ok() {
                    readiness.set_flag("api_ok", true);
                    readiness.set_flag("gateway_ok", true);
                }
                (direct, None)
            } else {
                let paper = Arc::new(
                    PaperExecutionGateway::with_market_store(Arc::clone(&market_store))
                        .reading_from(Arc::new(DirectClobGateway::new((*clob_client).clone()))),
                );
                readiness.set_flag("api_ok", true);
                readiness.set_flag("gateway_ok", true);
                (paper.clone(), Some(paper))
            };

        let market_ws_url = {
            let custom = cfg.str_at(&["polymarket", "market_ws_url"]);
            if custom.is_empty() {
                DEFAULT_MARKET_WS_URL.to_owned()
            } else {
                custom
            }
        };
        let market_service = Arc::new(
            MarketDataService::new(Arc::clone(&market_store), Arc::clone(&gateway))
                .with_transport_and_ws_url(Some(transport.clone()), market_ws_url),
        );

        let intent_registry = Arc::new(IntentRegistry::new());
        let _ = intent_registry.restore_from_postgres(&pool).await?;

        let permissions = Arc::new(TradingPermissionService::default());
        sync_trading_permissions_from_db_and_config(&pool, &cfg, &permissions).await?;

        let gamma_reader = Arc::new(GammaMarketMetadataReader::with_defaults(Arc::clone(
            &gamma_client,
        )
            as Arc<dyn crate::enrichment::GammaMarketLookupPort>));

        let pool_arc = Arc::new(pool);
        let execution_coordinator = Arc::new(
            ExecutionCoordinator::new(
                Arc::clone(&pool_arc),
                Arc::clone(&intent_registry),
                Arc::clone(&market_store),
                Arc::clone(&presign_pool),
                Arc::clone(&gateway),
                signer_mode,
                FeeReservationEngine::default(),
                Arc::clone(&permissions),
            )
            .with_safety_gates(
                AccountCapPolicy::from_config(&cfg),
                AccountRiskAdmission::from_config(&cfg),
                AccountLossPolicy::from_config(&cfg),
                false,
                Arc::clone(&geoblocked),
            )
            .with_gamma_reader(Arc::clone(&gamma_reader)),
        );

        let vr = VenueReconciler::new(
            Arc::clone(&pool_arc),
            Arc::clone(&gateway),
            if is_live {
                Some(Arc::clone(&data_client))
            } else {
                None
            },
            Arc::clone(&intent_registry),
        );
        let venue_reconciler = Arc::new(vr);

        // Hydrate durable PG market re-entry locks into `CopyTaskRuntimeCoordinator::locks` on startup!
        let policy_coordinator = Arc::new(CopyTaskRuntimeCoordinator::new(if is_live {
            TaskRunMode::Live
        } else {
            TaskRunMode::Paper
        }));
        if let Ok(pg_locks) = ReentryLocksRepo::list_all(&pool_arc, None).await {
            for lk in pg_locks {
                policy_coordinator.locks.lock(
                    &lk.follower_account,
                    &lk.task_id,
                    &lk.leader_wallet,
                    &lk.market_id,
                );
            }
        }

        // Wire off-hot-path `SourceEventEnricher` (Gamma + RPC pUSD + Data API).
        let rpc_url = cfg.polymarket_rpc_url();
        let collateral_port: Option<Arc<dyn LeaderCollateralPort>> = if !rpc_url.is_empty() {
            RpcPusdCollateralReader::new(&rpc_url)
                .ok()
                .map(|r| Arc::new(r) as Arc<dyn LeaderCollateralPort>)
        } else {
            None
        };
        let event_enricher = Arc::new(SourceEventEnricher::with_defaults(
            Arc::clone(&gamma_reader),
            collateral_port,
            Some(Arc::clone(&data_client) as Arc<dyn crate::enrichment::LeaderPositionsPort>),
        ));

        // Acquire single-owner lease and run startup recovery reconciliation when an operator funder wallet is configured.
        // Fail closed if recovery activation fails!
        let mut initial_lease: Option<AccountOwnerLease> = None;
        if let Some(funder) = default_funder {
            let funder_hex = funder.to_lower_hex();
            let canonical_id = resolve_canonical_account_id(&cfg, &funder_hex);
            let rev = AccountOwnershipRepo::ensure_ready_account(
                &pool_arc,
                canonical_id,
                "polymarket",
                i64::try_from(POLYGON_CHAIN_ID).unwrap_or(137),
                &funder_hex,
                &funder_hex,
            )
            .await?;
            let active_lease =
                take_over_account(&pool_arc, &venue_reconciler, canonical_id, rev, &funder_hex)
                    .await?;
            initial_lease = Some(active_lease);
        }
        readiness.set_flag("reconciler_ok", true);
        readiness.set_flag("drift_ok", true);
        readiness.record_reconciliation_now();
        // The venue rejects a BUY until it has read the wallet's balance and allowance once, and a
        // refused BUY is not repeated. Exits do not need it, so a failure stops nothing.
        if is_live {
            refresh_collateral_allowance(gateway.as_ref()).await;
        }

        Ok(Self {
            cfg,
            pool: pool_arc,
            readiness,
            telemetry,
            permissions,
            presign_pool,
            intent_registry,
            market_store,
            market_service,
            gateway,
            paper_gateway,
            clob_client,
            data_client,
            gamma_client,
            l2_session,
            execution_coordinator,
            venue_reconciler,
            policy_coordinator,
            event_enricher,
            held_lease: Arc::new(Mutex::new(initial_lease)),
            default_funder,
            default_owner,
            local_signer_for_warmer,
            geoblocked,
        })
    }

    /// Spawn all supervised runtime loops and the optional `:9102` HTTP listener.
    pub async fn start(self) -> BotResult<BotRuntimeHandle> {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (watched_tokens_tx, watched_tokens_rx) = watch::channel::<Vec<String>>(Vec::new());
        let (watched_leaders_tx, watched_leaders_rx) =
            watch::channel::<Vec<EvmAddress>>(Vec::new());
        let (signal_tx, signal_rx) = mpsc::channel::<OrderFilledSignal>(1024);
        let positions = PositionOrder::default();
        let reconcile_notify = Arc::new(Notify::new());

        let data_dir = resolve_data_dir(&self.cfg);
        let _ = std::fs::create_dir_all(&data_dir);
        let sqlite_detection_path = {
            let configured = self.cfg.str_at(&["detection", "native", "state_path"]);
            if configured.is_empty() {
                data_dir.join("native_detection.sqlite3")
            } else {
                let p = PathBuf::from(&configured);
                if p.is_absolute() {
                    p
                } else {
                    self.cfg.deployment_root.join(p)
                }
            }
        };
        let shared_sqlite_detection_state = Arc::new(Mutex::new(SqliteDetectionState::open(
            &sqlite_detection_path,
            50_000,
        )?));

        let mut server_handles = Vec::new();
        let mut worker_handles = Vec::new();
        let mut metrics_local_addr = None;

        // 1. `:9102` Health & Prometheus Metrics server
        if self.cfg.bool_at(&["app", "enable_metrics_server"], false) {
            let host = {
                let h = self.cfg.str_at(&["app", "metrics_bind_host"]);
                if h.is_empty() {
                    "127.0.0.1".to_owned()
                } else {
                    h
                }
            };
            let port = self.cfg.u16_at(&["app", "metrics_port"], 9102);
            let listener = TcpListener::bind(format!("{host}:{port}"))
                .await
                .map_err(|e| BotError::Transport(format!("bind metrics server failed: {e}")))?;
            metrics_local_addr = listener.local_addr().ok();
            let router = build_health_router(Arc::clone(&self.readiness));
            let mut stop_srv = shutdown_rx.clone();
            server_handles.push(tokio::spawn(async move {
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(async move {
                        let _ = stop_srv.wait_for(|&s| s).await;
                    })
                    .await;
            }));
        }

        // Prime initial leader watch list & entity counts synchronously before workers enter steady loop.
        let initial_leaders = refresh_state_and_leaders_once(
            &self.pool,
            &self.cfg,
            &self.permissions,
            &self.intent_registry,
            &self.readiness,
        )
        .await
        .unwrap_or_default();
        let _ = watched_leaders_tx.send(initial_leaders);

        // 3. `trading-control-and-task-refresh` supervised loop
        {
            let pool = Arc::clone(&self.pool);
            let cfg = self.cfg.clone();
            let perms = Arc::clone(&self.permissions);
            let intents = Arc::clone(&self.intent_registry);
            let readiness = Arc::clone(&self.readiness);
            let telemetry = Arc::clone(&self.telemetry);
            let leaders_tx = watched_leaders_tx.clone();
            let stop_rx = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "trading_control_refresh",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_rx,
                move |mut srx| {
                    let pool = Arc::clone(&pool);
                    let cfg = cfg.clone();
                    let perms = Arc::clone(&perms);
                    let intents = Arc::clone(&intents);
                    let readiness = Arc::clone(&readiness);
                    let _telemetry = Arc::clone(&telemetry);
                    let leaders_tx = leaders_tx.clone();
                    async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(2));
                        ticker.tick().await;
                        loop {
                            tokio::select! {
                                _ = srx.changed() => {
                                    if *srx.borrow() {
                                        return Ok(());
                                    }
                                }
                                _ = ticker.tick() => {
                                    if let Ok(next_leaders) = refresh_state_and_leaders_once(
                                        &pool,
                                        &cfg,
                                        &perms,
                                        &intents,
                                        &readiness,
                                    ).await {
                                        leaders_tx.send_if_modified(|cur| {
                                            if *cur == next_leaders {
                                                false
                                            } else {
                                                *cur = next_leaders;
                                                true
                                            }
                                        });
                                    }
                                }
                            }
                        }
                    }
                },
            ));
        }

        // 4. `owner-lease-renewal` supervised loop
        if self.held_lease.lock().is_some() {
            let pool = Arc::clone(&self.pool);
            let held = Arc::clone(&self.held_lease);
            let stop_rx = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "owner_lease_renewal",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_rx,
                move |mut srx| {
                    let pool = Arc::clone(&pool);
                    let held = Arc::clone(&held);
                    async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(15));
                        ticker.tick().await;
                        loop {
                            tokio::select! {
                                _ = srx.changed() => {
                                    if *srx.borrow() {
                                        return Ok(());
                                    }
                                }
                                _ = ticker.tick() => {
                                    let current_opt = held.lock().clone();
                                    if let Some(cur) = current_opt
                                        && let Ok(renewed) = AccountOwnershipRepo::renew_lease(&pool, &cur, 60).await
                                    {
                                        *held.lock() = Some(renewed);
                                    }
                                }
                            }
                        }
                    }
                },
            ));
        }

        let is_live = self.cfg.trading_mode() == "live";
        if is_live && self.l2_session.is_some() {
            self.readiness.set_flag("api_ok", true);
            self.readiness.set_flag("gateway_ok", true);
        }

        // 6. `subscription-reconciler` + `market-wss-supervisor`
        {
            let sub_rec = Arc::new(SubscriptionReconciler::new(
                Arc::clone(&self.pool),
                watched_tokens_tx,
            ));
            let _ = sub_rec.reconcile_once().await;
            let stop_sub = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "subscription_reconciler",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_sub,
                move |srx| {
                    let sub_rec = Arc::clone(&sub_rec);
                    async move {
                        sub_rec
                            .run_until_shutdown(Duration::from_secs(3), srx)
                            .await
                    }
                },
            ));

            let mkt_svc = Arc::clone(&self.market_service);
            let readiness = Arc::clone(&self.readiness);
            let stop_ws = shutdown_rx.clone();
            let wrx = watched_tokens_rx.clone();
            worker_handles.push(supervise_worker(
                "market_wss_supervisor",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_ws,
                move |srx| {
                    let mkt_svc = Arc::clone(&mkt_svc);
                    let readiness = Arc::clone(&readiness);
                    let wrx = wrx.clone();
                    async move {
                        readiness.set_flag("wss_market_ok", true);
                        readiness.set_flag("market_data_ready", true);
                        mkt_svc.run_ws_supervisor(wrx, srx).await
                    }
                },
            ));
        }

        // 7. `user-wss-supervisor` + consumer + `ManualSyncService` (operator live mode with L2 credentials)
        if is_live {
            if let Some(ref l2) = self.l2_session {
                let user_ws_url = {
                    let custom = self.cfg.str_at(&["polymarket", "user_ws_url"]);
                    if custom.is_empty() {
                        DEFAULT_USER_WS_URL.to_owned()
                    } else {
                        custom
                    }
                };
                let (user_ev_tx, mut user_ev_rx) = mpsc::channel::<UserOrderWsEvent>(512);
                let creds = l2.credentials.clone();
                let stop_uws = shutdown_rx.clone();
                let readiness_uws = Arc::clone(&self.readiness);
                let (markets_tx, markets_rx) = watch::channel::<Vec<String>>(Vec::new());

                // Dynamically feed held position condition_ids to Operator User WS.
                if let Some(funder) = self.default_funder {
                    let pool_m = Arc::clone(&self.pool);
                    let f_hex = funder.to_lower_hex();
                    let mut srx_m = shutdown_rx.clone();
                    worker_handles.push(tokio::spawn(async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(10));
                        loop {
                            let conds: Vec<String> = sqlx::query_scalar(
                                "SELECT DISTINCT condition_id FROM positions
                                 WHERE LOWER(user_id) = LOWER($1) AND ABS(size_tokens::numeric) > 0.0001
                                 LIMIT 200",
                            )
                            .bind(&f_hex)
                            .fetch_all(&*pool_m)
                            .await
                            .unwrap_or_default();
                            let _ = markets_tx.send_if_modified(|cur| {
                                if *cur == conds {
                                    false
                                } else {
                                    *cur = conds;
                                    true
                                }
                            });
                            tokio::select! {
                                _ = srx_m.changed() => {
                                    if *srx_m.borrow() { break; }
                                }
                                _ = ticker.tick() => {}
                            }
                        }
                    }));
                }

                worker_handles.push(supervise_worker(
                    "user_wss_supervisor",
                    Arc::clone(&self.readiness),
                    Arc::clone(&self.telemetry),
                    stop_uws,
                    move |srx| {
                        let ws_url = user_ws_url.clone();
                        let creds = creds.clone();
                        let tx = user_ev_tx.clone();
                        let mrx = markets_rx.clone();
                        let readiness = Arc::clone(&readiness_uws);
                        async move {
                            readiness.set_flag("wss_user_ok", true);
                            let res =
                                run_user_ws_supervisor_dynamic(&ws_url, creds, mrx, tx, srx).await;
                            readiness.set_flag("wss_user_ok", false);
                            res
                        }
                    },
                ));

                let manual_sync_notify = Arc::new(Notify::new());
                if let Some(funder) = self.default_funder {
                    let f_hex = funder.to_lower_hex();
                    let ms = Arc::new(ManualSyncService::new(
                        Arc::clone(&self.pool),
                        Arc::clone(&self.data_client),
                        Arc::clone(&self.market_store),
                        f_hex.clone(),
                        f_hex,
                        Arc::clone(&self.telemetry),
                    ));
                    let ms_n = Arc::clone(&manual_sync_notify);
                    let stop_ms = shutdown_rx.clone();
                    worker_handles.push(supervise_worker(
                        "operator_manual_sync",
                        Arc::clone(&self.readiness),
                        Arc::clone(&self.telemetry),
                        stop_ms,
                        move |srx| {
                            let ms = Arc::clone(&ms);
                            let n = Arc::clone(&ms_n);
                            async move { ms.run_until_shutdown(n, Duration::from_secs(30), srx).await }
                        },
                    ));
                }

                let pool = Arc::clone(&self.pool);
                let market_store = Arc::clone(&self.market_store);
                let readiness_cons = Arc::clone(&self.readiness);
                let rec_notify = Arc::clone(&reconcile_notify);
                let ms_notify = Arc::clone(&manual_sync_notify);
                let default_uid = self
                    .default_funder
                    .map(|a| a.to_lower_hex())
                    .unwrap_or_default();
                let mut stop_cons = shutdown_rx.clone();
                worker_handles.push(tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = stop_cons.changed() => {
                                if *stop_cons.borrow() {
                                    break;
                                }
                            }
                            ev_opt = user_ev_rx.recv() => {
                                let Some(ev) = ev_opt else { break; };
                                if let Some(ref aid) = ev.asset_id {
                                    market_store.evict(aid);
                                }
                                let kind_str = match ev.kind {
                                    UserOrderEventKind::Placement => Some("PLACEMENT"),
                                    UserOrderEventKind::Update => Some("UPDATE"),
                                    UserOrderEventKind::Cancellation => Some("CANCELLATION"),
                                    UserOrderEventKind::TradeMatched
                                    | UserOrderEventKind::TradeMined
                                    | UserOrderEventKind::TradeRetrying
                                    | UserOrderEventKind::TradeConfirmed
                                    | UserOrderEventKind::TradeFailed => {
                                        readiness_cons.record_fill_observed();
                                        None
                                    }
                                };
                                if let Some(k) = kind_str
                                    && !default_uid.is_empty()
                                {
                                    let _ = OrdersAndFillsRepo::record_user_wss_order_evidence(
                                        &pool,
                                        &default_uid,
                                        &ev.order_id,
                                        k,
                                        ev.size_matched.unwrap_or(Decimal::ZERO),
                                        i64::try_from(ev.timestamp_ms).unwrap_or(0),
                                    )
                                    .await;
                                }
                                rec_notify.notify_one();
                                ms_notify.notify_one();
                            }
                        }
                    }
                }));
            }
        } else {
            self.readiness.set_flag("wss_user_ok", true);
        }

        // 7c. Operator cash observation sync & local PreSignPool warmer loop
        if is_live && self.default_funder.is_some() && self.held_lease.lock().is_some() {
            let pool_cash = Arc::clone(&self.pool);
            let gw_cash = Arc::clone(&self.gateway);
            let held_cash = Arc::clone(&self.held_lease);
            let readiness_cash = Arc::clone(&self.readiness);
            let stop_cash = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "operator_cash_sync",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_cash,
                move |mut srx| {
                    let pool = Arc::clone(&pool_cash);
                    let gw = Arc::clone(&gw_cash);
                    let held = Arc::clone(&held_cash);
                    let readiness = Arc::clone(&readiness_cash);
                    async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(20));
                        let mut allowance_read_at = Instant::now();
                        let mut failures = 0_u32;
                        loop {
                            tokio::select! {
                                _ = srx.changed() => {
                                    if *srx.borrow() { return Ok(()); }
                                }
                                _ = ticker.tick() => {
                                    if allowance_read_at.elapsed() >= ALLOWANCE_REFRESH_INTERVAL {
                                        refresh_collateral_allowance(gw.as_ref()).await;
                                        allowance_read_at = Instant::now();
                                    }
                                    let lease_opt = held.lock().clone();
                                    if let Some(l) = lease_opt {
                                        let read = refresh_account_cash_observation_once(
                                            &pool,
                                            gw.as_ref(),
                                            l.canonical_account_id,
                                            l.owner_id,
                                            l.epoch,
                                        )
                                        .await;
                                        failures = if matches!(read, Ok(true)) { 0 } else { failures + 1 };
                                        readiness.set_flag("api_ok", failures < CASH_READ_FAILURES);
                                    }
                                }
                            }
                        }
                    }
                },
            ));
        }

        if let (Some(local_signer), Some(funder)) =
            (self.local_signer_for_warmer.clone(), self.default_funder)
        {
            let pool_w = Arc::clone(&self.pool);
            let mstore_w = Arc::clone(&self.market_store);
            let ps_w = Arc::clone(&self.presign_pool);
            let held_w = Arc::clone(&self.held_lease);
            let perms_w = Arc::clone(&self.permissions);
            let stop_w = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "presign_pool_warmer",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_w,
                move |mut srx| {
                    let pool = Arc::clone(&pool_w);
                    let mstore = Arc::clone(&mstore_w);
                    let ps = Arc::clone(&ps_w);
                    let signer = Arc::clone(&local_signer);
                    let held = Arc::clone(&held_w);
                    let perms = Arc::clone(&perms_w);
                    async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(10));
                        ticker.tick().await;
                        loop {
                            tokio::select! {
                                _ = srx.changed() => {
                                    if *srx.borrow() { return Ok(()); }
                                }
                                _ = ticker.tick() => {
                                    let lease_opt = held.lock().clone();
                                    let (cid, epoch) = lease_opt
                                        .map(|l| (l.canonical_account_id, u64::try_from(l.epoch.max(1)).unwrap_or(1)))
                                        .unwrap_or((Uuid::nil(), 1));
                                    let stop_gen = perms.snapshot().generation.max(1);
                                    let _ = warm_presign_pool_once(
                                        &pool, &mstore, &ps, &signer, funder, cid, epoch, stop_gen,
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                },
            ));
        }

        // 8. `onchain-detection-supervisor` + `copy-execution-worker`
        {
            let sqlite_state = Arc::clone(&shared_sqlite_detection_state);
            let sell_guard = Arc::new(LeaderSellScopeGuard::new());

            let det_cfg = OnchainDetectionConfig {
                rpc_ws_url: self.cfg.polymarket_rpc_ws_url(),
                rpc_http_url: non_empty_opt(self.cfg.polymarket_rpc_url()),
                bravado: BravadoFeedConfig::from_credentials(
                    &self.cfg.str_at(&["detection", "bravado", "api_key"]),
                    &self.cfg.str_at(&["detection", "bravado", "api_secret"]),
                )?,
                overlap_blocks: self
                    .cfg
                    .u64_at(&["detection", "native", "recovery_overlap"], 8),
                maximum_gap_blocks: self
                    .cfg
                    .u64_at(&["detection", "native", "recovery_maximum_gap"], 7_500),
                verify_erc1155_prefill: self
                    .cfg
                    .bool_at(&["detection", "verify_erc1155_prefill"], true),
                ..OnchainDetectionConfig::default()
            };

            let has_detection_source = det_cfg.rpc_ws_url.is_some()
                || det_cfg.rpc_http_url.is_some()
                || det_cfg.bravado.is_some();

            let det_sup = Arc::new(
                OnchainDetectionSupervisor::new(
                    det_cfg,
                    sqlite_state,
                    sell_guard,
                    Some((*self.pool).clone()),
                )?
                .with_flash_feed(Arc::clone(&self.policy_coordinator.flash_feed))
                .with_positions(positions.clone())
                .with_telemetry(Arc::clone(&self.telemetry)),
            );
            // Truthful detection readiness: paper mode or active configured RPC/WS source!
            self.readiness
                .set_flag("detection_ok", !is_live || has_detection_source);

            let stx_det = signal_tx.clone();
            let wrx_det = watched_leaders_rx.clone();
            let stop_det = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "onchain_detection",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_det,
                move |srx| {
                    let sup = Arc::clone(&det_sup);
                    let wrx = wrx_det.clone();
                    let stx = stx_det.clone();
                    async move { sup.run_until_shutdown(wrx, stx, srx).await }
                },
            ));

            // Copy execution worker consuming `OrderFilledSignal`s enrichment & multi-account dispatch
            let exec_ctx = CopySignalWorkerContext {
                cfg: self.cfg.clone(),
                pool: Arc::clone(&self.pool),
                readiness: Arc::clone(&self.readiness),
                telemetry: Arc::clone(&self.telemetry),
                market_service: Arc::clone(&self.market_service),
                policy_coordinator: Arc::clone(&self.policy_coordinator),
                event_enricher: Arc::clone(&self.event_enricher),
                execution_coordinator: Arc::clone(&self.execution_coordinator),
                intent_registry: Arc::clone(&self.intent_registry),
                held_lease: Arc::clone(&self.held_lease),
                default_funder: self.default_funder,
                default_owner: self.default_owner,
                reconcile_notify: Arc::clone(&reconcile_notify),
                detection_state: Arc::clone(&shared_sqlite_detection_state),
                positions: positions.clone(),
                is_live,
            };
            self.readiness.set_flag("copy_workers_ok", true);
            let mut stop_copy = shutdown_rx.clone();
            worker_handles.push(tokio::spawn(async move {
                run_copy_execution_worker(exec_ctx, signal_rx, &mut stop_copy).await;
            }));
        }

        // 9. `protective-risk-monitor` & `fak-recovery` supervised loop
        {
            let owner = OrderOwner {
                funder: self.default_funder,
                signer: self.default_owner,
                lease: Arc::clone(&self.held_lease),
            };
            let pool = Arc::clone(&self.pool);
            let market_store = Arc::clone(&self.market_store);
            let market_service = Arc::clone(&self.market_service);
            let execution = Arc::clone(&self.execution_coordinator);
            let readiness = Arc::clone(&self.readiness);
            let telemetry = Arc::clone(&self.telemetry);
            let reconcile_notify = Arc::clone(&reconcile_notify);
            worker_handles.push(supervise_worker(
                "protective_risk_monitor",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                shutdown_rx.clone(),
                move |mut srx| {
                    let mut monitor = ExitMonitor {
                        pool: Arc::clone(&pool),
                        market_store: Arc::clone(&market_store),
                        market_service: Arc::clone(&market_service),
                        execution: Arc::clone(&execution),
                        owner: owner.clone(),
                        is_live,
                        telemetry: Arc::clone(&telemetry),
                        reconcile_notify: Arc::clone(&reconcile_notify),
                        failures: HashMap::new(),
                        rest_reads: HashMap::new(),
                    };
                    let readiness = Arc::clone(&readiness);
                    async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(2));
                        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        loop {
                            tokio::select! {
                                _ = srx.wait_for(|&stop| stop) => return Ok(()),
                                _ = ticker.tick() => {}
                            }
                            if let Err(error) = release_expired_reservations(&monitor.pool).await {
                                tracing::warn!(%error, "expired reservations not released");
                            }
                            match monitor.check_once().await {
                                Ok(()) => readiness.record_risk_check_now(),
                                Err(error) => tracing::error!(%error, "open positions not checked"),
                            }
                            let _ = check_fak_partial_fills_once(
                                &monitor.pool,
                                &monitor.reconcile_notify,
                            )
                            .await;
                        }
                    }
                },
            ));
        }

        // Close the positions of markets that have a result.
        {
            let pool = Arc::clone(&self.pool);
            let gamma = Arc::clone(&self.gamma_client);
            let telemetry = Arc::clone(&self.telemetry);
            let user_id = resolve_follower_user_id("", self.default_funder);
            worker_handles.push(supervise_worker(
                "settlement",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                shutdown_rx.clone(),
                move |mut srx| {
                    let pool = Arc::clone(&pool);
                    let gamma = Arc::clone(&gamma);
                    let telemetry = Arc::clone(&telemetry);
                    let user_id = user_id.clone();
                    async move {
                        let mut ticker = tokio::time::interval(SETTLEMENT_INTERVAL);
                        loop {
                            tokio::select! {
                                _ = srx.wait_for(|&stop| stop) => return Ok(()),
                                _ = ticker.tick() => {}
                            }
                            if let Err(error) = settle_resolved_positions(
                                &pool, &gamma, &telemetry, &user_id, !is_live,
                            )
                            .await
                            {
                                tracing::warn!(%error, "resolved markets not settled");
                            }
                        }
                    }
                },
            ));
        }

        // 10. `venue-reconciliation-loop`
        {
            let pool = Arc::clone(&self.pool);
            let reconciler = Arc::clone(&self.venue_reconciler);
            let readiness = Arc::clone(&self.readiness);
            let telemetry = Arc::clone(&self.telemetry);
            let rec_notify = Arc::clone(&reconcile_notify);
            let default_funder = self.default_funder;
            let stop_rec = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "venue_reconciler",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_rec,
                move |mut srx| {
                    let pool = Arc::clone(&pool);
                    let reconciler = Arc::clone(&reconciler);
                    let readiness = Arc::clone(&readiness);
                    let telemetry = Arc::clone(&telemetry);
                    let rec_notify = Arc::clone(&rec_notify);
                    async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(5));
                        ticker.tick().await;
                        loop {
                            tokio::select! {
                                _ = srx.changed() => {
                                    if *srx.borrow() {
                                        return Ok(());
                                    }
                                }
                                () = rec_notify.notified() => {}
                                _ = ticker.tick() => {}
                            }
                            if *srx.borrow() {
                                return Ok(());
                            }
                            let users = collect_users_with_pending_orders(&pool, default_funder)
                                .await
                                .unwrap_or_default();
                            for uid in users {
                                let reconciled = reconciler
                                    .reconcile_pending_orders_for_user(&uid, false)
                                    .await;
                                if let Err(error) = &reconciled {
                                    tracing::warn!(%error, "open orders not reconciled");
                                }
                                if let Ok(summary) = reconciled {
                                    let count = summary
                                        .get("inspected_count")
                                        .and_then(Value::as_u64)
                                        .unwrap_or(0);
                                    if count > 0 {
                                        telemetry.emit(
                                            TelemetryEventType::Reconciliation,
                                            "venue_reconciler",
                                            json!({
                                                "user_ref": uid,
                                                "checked_count": count,
                                            }),
                                        );
                                    }
                                }
                            }
                            readiness.set_flag("reconciler_ok", true);
                            readiness.set_flag("drift_ok", true);
                            readiness.record_reconciliation_now();
                        }
                    }
                },
            ));
        }

        // Supervised live geoblock compliance monitor (fails closed on errors and recovers
        // safely once the Polymarket geoblock endpoint explicitly confirms `blocked = false`).
        if self.cfg.trading_mode() == "live" && self.cfg.enforce_geoblock() {
            let clob = Arc::clone(&self.clob_client);
            let geo_flag = Arc::clone(&self.geoblocked);
            let stop_geo = shutdown_rx.clone();
            worker_handles.push(supervise_worker(
                "geoblock_monitor",
                Arc::clone(&self.readiness),
                Arc::clone(&self.telemetry),
                stop_geo,
                move |mut srx| {
                    let clob = Arc::clone(&clob);
                    let geo_flag = Arc::clone(&geo_flag);
                    async move {
                        loop {
                            let delay = if geo_flag.load(Ordering::Acquire) {
                                Duration::from_secs(60)
                            } else {
                                Duration::from_secs(300)
                            };
                            tokio::select! {
                                _ = srx.changed() => {
                                    if *srx.borrow() {
                                        return Ok(());
                                    }
                                }
                                _ = tokio::time::sleep(delay) => {
                                    match clob.is_geoblocked().await {
                                        Ok(false) => {
                                            geo_flag.store(false, Ordering::Release);
                                        }
                                        Ok(true) => {
                                            tracing::error!("geoblock_check_blocked_live_entries");
                                            geo_flag.store(true, Ordering::Release);
                                        }
                                        Err(err) => {
                                            tracing::error!(
                                                error = %err,
                                                "geoblock_check_unavailable_fail_closed"
                                            );
                                            geo_flag.store(true, Ordering::Release);
                                        }
                                    }
                                }
                            }
                        }
                    }
                },
            ));
        }

        let _ = self.gateway.as_ref();
        let _ = self.data_client.as_ref();
        let _ = self.gamma_client.as_ref();
        let _ = self.geoblocked.as_ref();

        self.telemetry.emit(
            TelemetryEventType::RuntimeState,
            "runtime_engine",
            json!({
                "state": "started",
                "mode": self.cfg.trading_mode(),
            }),
        );

        Ok(BotRuntimeHandle {
            readiness: self.readiness,
            telemetry: self.telemetry,
            permissions: self.permissions,
            market_store: self.market_store,
            paper_gateway: self.paper_gateway,
            signal_tx,
            flash_feed: Arc::clone(&self.policy_coordinator.flash_feed),
            positions,
            reconcile_notify,
            metrics_local_addr,
            shutdown_tx,
            pool: (*self.pool).clone(),
            held_lease: self.held_lease,
            worker_handles,
            server_handles,
        })
    }

    /// Run `BotRuntimeEngine` until `SIGINT` or `SIGTERM`, then shut down cleanly.
    pub async fn run_until_signal(cfg: AppConfig, pool: PgPool) -> BotResult<()> {
        let engine = Self::build(cfg, pool).await?;
        let handle = engine.start().await?;
        wait_for_termination_signal().await;
        handle.shutdown().await
    }
}

/// Wait for `SIGINT` (`Ctrl-C`) or POSIX `SIGTERM`.
pub async fn wait_for_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn supervise_worker<F, Fut>(
    name: &'static str,
    readiness: Arc<ReadinessTracker>,
    telemetry: Arc<TelemetryHub>,
    mut shutdown_rx: watch::Receiver<bool>,
    mut factory: F,
) -> JoinHandle<()>
where
    F: FnMut(watch::Receiver<bool>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = BotResult<()>> + Send + 'static,
{
    tokio::spawn(async move {
        let mut restart_timestamps: Vec<Instant> = Vec::new();
        let mut backoff = Duration::from_millis(250);

        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            let res = factory(shutdown_rx.clone()).await;
            if *shutdown_rx.borrow() {
                return;
            }
            if res.is_ok() {
                return;
            }

            let now = Instant::now();
            restart_timestamps.retain(|ts| now.duration_since(*ts) < Duration::from_secs(60));
            restart_timestamps.push(now);

            if restart_timestamps.len() > 5 {
                readiness.set_flag("supervisor_ok", false);
                telemetry.emit(
                    TelemetryEventType::RuntimeState,
                    "supervisor",
                    json!({
                        "worker": name,
                        "status": "exhausted_restart_budget",
                    }),
                );
                return;
            }

            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                }
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(Duration::from_secs(15));
        }
    })
}

fn non_empty_opt(val: String) -> Option<String> {
    if val.trim().is_empty() {
        None
    } else {
        Some(val)
    }
}

fn resolve_data_dir(cfg: &AppConfig) -> PathBuf {
    let raw = cfg.str_at(&["app", "data_dir"]);
    if raw.is_empty() {
        cfg.deployment_root.join("data")
    } else {
        let p = PathBuf::from(&raw);
        if p.is_absolute() {
            p
        } else {
            cfg.deployment_root.join(p)
        }
    }
}

pub(crate) fn resolve_canonical_account_id(cfg: &AppConfig, funder_lc: &str) -> Uuid {
    let configured = cfg.str_at(&["wallet", "canonical_account_id"]);
    if !configured.is_empty()
        && let Ok(parsed) = Uuid::parse_str(&configured)
        && !parsed.is_nil()
    {
        return parsed;
    }
    Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!("pmcopy:polymarket:137:{funder_lc}").as_bytes(),
    )
}

pub(crate) fn build_execution_signer_mode(
    cfg: &AppConfig,
    trading_mode: &str,
) -> BotResult<(
    ExecutionSignerMode,
    Option<EvmAddress>,
    Option<Arc<LocalEoaSigner>>,
)> {
    if trading_mode != "live" {
        let owner_opt = {
            let pk = cfg.str_at(&["wallet", "private_key"]);
            if !pk.is_empty() {
                LocalEoaSigner::from_hex_private_key(&pk)
                    .ok()
                    .map(|s| s.address())
            } else {
                EvmAddress::from_str(&cfg.str_at(&["wallet", "owner_address"])).ok()
            }
        };
        return Ok((ExecutionSignerMode::Paper, owner_opt, None));
    }

    let pk = cfg.str_at(&["wallet", "private_key"]);
    let signer = LocalEoaSigner::from_hex_private_key(&pk)?;
    let warmer_signer = LocalEoaSigner::from_hex_private_key(&pk)?;
    let owner = signer.address();
    Ok((
        ExecutionSignerMode::Local(signer),
        Some(owner),
        Some(Arc::new(warmer_signer)),
    ))
}

/// The stop that the settings ask for. Only `app.kill_switch` also holds back protective exits.
fn configured_stop(cfg: &AppConfig) -> Option<&'static str> {
    if cfg.bool_at(&["app", "kill_switch"], false) {
        Some("runtime.full_stop")
    } else if cfg.bool_at(&["execution", "kill_switch"], false) {
        Some("execution.kill_switch")
    } else {
        None
    }
}

async fn sync_trading_permissions_from_db_and_config(
    pool: &PgPool,
    cfg: &AppConfig,
    permissions: &TradingPermissionService,
) -> BotResult<()> {
    let (db_enabled, db_gen, db_reason) = TradingControlRepo::get_platform_state(pool).await?;
    let gen_u64 = u64::try_from(db_gen.max(0)).unwrap_or(0);
    if let Some(reason) = configured_stop(cfg) {
        let _ = permissions.apply_state(true, reason, gen_u64.saturating_add(1))?;
    } else {
        let _ = permissions.apply_state(!db_enabled, db_reason, gen_u64)?;
    }
    Ok(())
}

async fn refresh_state_and_leaders_once(
    pool: &PgPool,
    cfg: &AppConfig,
    permissions: &TradingPermissionService,
    intent_registry: &IntentRegistry,
    readiness: &ReadinessTracker,
) -> BotResult<Vec<EvmAddress>> {
    sync_trading_permissions_from_db_and_config(pool, cfg, permissions).await?;

    let active_tasks = ExtendedCopyTaskRepo::list_active_tasks(pool).await?;
    let active_reservations = ReservationsRepo::list_active(pool).await?;
    let stale_locks = StaleLocksRepo::list_stale_submission_locks(pool, 120, None).await?;

    let mut leader_set = BTreeSet::new();
    for t in &active_tasks {
        if let Ok(addr) = EvmAddress::from_str(&t.leader_wallet) {
            leader_set.insert(addr);
        }
    }

    let leaders_vec: Vec<EvmAddress> = leader_set.into_iter().collect();
    readiness.set_entity_counts(
        i64::try_from(leaders_vec.len()).unwrap_or(0),
        i64::try_from(active_tasks.len()).unwrap_or(0),
        i64::try_from(intent_registry.tracked_len()).unwrap_or(0),
        i64::try_from(active_reservations.len()).unwrap_or(0),
        i64::try_from(stale_locks.len()).unwrap_or(0),
    );
    Ok(leaders_vec)
}

struct CopySignalWorkerContext {
    cfg: AppConfig,
    pool: Arc<PgPool>,
    readiness: Arc<ReadinessTracker>,
    telemetry: Arc<TelemetryHub>,
    market_service: Arc<MarketDataService>,
    policy_coordinator: Arc<CopyTaskRuntimeCoordinator>,
    event_enricher: Arc<SourceEventEnricher>,
    execution_coordinator: Arc<ExecutionCoordinator>,
    intent_registry: Arc<IntentRegistry>,
    held_lease: Arc<Mutex<Option<AccountOwnerLease>>>,
    default_funder: Option<EvmAddress>,
    default_owner: Option<EvmAddress>,
    reconcile_notify: Arc<Notify>,
    detection_state: Arc<Mutex<SqliteDetectionState>>,
    positions: PositionOrder,
    is_live: bool,
}

/// How a copy ended for now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyStep {
    Done,
    /// An earlier order in the same outcome has no final result yet.
    Busy,
    /// Polymarket does not name the market, or nobody quotes a price, just now.
    Unavailable,
}

/// The share of one task in a leader trade that could not be decided yet.
///
/// Leaders often leave a position in several fills within seconds. The second one has to wait for
/// the order that copies the first, or the follower would keep what it sold.
struct WaitingCopy {
    task: CopyTask,
    signal: Arc<OrderFilledSignal>,
    enriched: Arc<EnrichedEventFields>,
    event_id: String,
    since: Instant,
    next_try: Instant,
    pause: Duration,
}

impl WaitingCopy {
    fn is_same_outcome(&self, other: &Self) -> bool {
        self.task.task_id == other.task.task_id && self.signal.token_id == other.signal.token_id
    }
}

/// Pause before a waiting copy is tried again. It doubles while the market or its price is unknown,
/// because each of these tries asks Polymarket.
const WAITING_RETRY: Duration = Duration::from_millis(500);
const WAITING_RETRY_MAX: Duration = Duration::from_secs(30);
/// After this long a waiting copy is given up and reported.
const WAITING_LIMIT: Duration = Duration::from_secs(600);

async fn run_copy_execution_worker(
    ctx: CopySignalWorkerContext,
    mut signal_rx: mpsc::Receiver<OrderFilledSignal>,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let mut waiting: VecDeque<WaitingCopy> = VecDeque::new();
    loop {
        let next_try = next_waiting(&waiting).map(|at| waiting[at].next_try);
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            received = signal_rx.recv() => {
                let Some(signal) = received else { break };
                // Without the tasks nobody knows who copies this trade, so it waits as well.
                let tasks = tokio::select! {
                    _ = shutdown_rx.wait_for(|&stop| stop) => break,
                    tasks = active_tasks(&ctx.pool) => tasks,
                };
                for copy in copies_of_signal(&ctx, signal, tasks).await {
                    let at = waiting.len();
                    if waiting.iter().any(|earlier| earlier.is_same_outcome(&copy)) {
                        waiting.push_back(copy);
                    } else {
                        run_copy(&ctx, copy, &mut waiting, at).await;
                    }
                }
            }
            () = tokio::time::sleep_until(next_try.unwrap_or_else(Instant::now).into()),
                if next_try.is_some() => {}
        }
        // One at a time, so that a new trade never waits for more than one of them.
        if let Some(at) = next_waiting(&waiting)
            && waiting[at].next_try <= Instant::now()
            && let Some(mut copy) = waiting.remove(at)
        {
            // The trader file may have changed meanwhile: a stopped trader is not copied any more.
            match current_task(&ctx, &copy).await {
                Ok(Some(task)) => copy.task = task,
                Ok(None) => {
                    tracing::warn!(task_id = %copy.task.task_id, "waiting copy dropped: trader stopped");
                    ctx.telemetry.emit(
                        TelemetryEventType::TradeSkip,
                        "policy_runtime",
                        json!({"task_id": copy.task.task_id, "reason": "task_not_active"}),
                    );
                    finish_copy(&ctx, &copy);
                    continue;
                }
                Err(error) => {
                    tracing::error!(%error, "waiting copy waits for the database");
                    copy.next_try = Instant::now() + WAITING_RETRY;
                    waiting.insert(at, copy);
                    continue;
                }
            }
            if copy.enriched.condition_id.is_empty() {
                let task = std::slice::from_ref(&copy.task);
                copy.enriched = Arc::new(enrich(&ctx, &copy.signal, task).await);
            }
            run_copy(&ctx, copy, &mut waiting, at).await;
        }
    }
}

/// The waiting copy to try next. Copies of one task in one outcome keep their order.
fn next_waiting(waiting: &VecDeque<WaitingCopy>) -> Option<usize> {
    (0..waiting.len())
        .filter(|&at| {
            !waiting
                .iter()
                .take(at)
                .any(|earlier| earlier.is_same_outcome(&waiting[at]))
        })
        .min_by_key(|&at| waiting[at].next_try)
}

/// The task as it is now, or `None` when it does not copy any more.
async fn current_task(
    ctx: &CopySignalWorkerContext,
    copy: &WaitingCopy,
) -> BotResult<Option<CopyTask>> {
    let task = CopyTaskRepo::get_task(&ctx.pool, &copy.task.task_id).await?;
    let leader = copy.signal.leader_wallet.to_lower_hex();
    Ok(task.filter(|task| {
        task.status == CopyTaskStatus::Active
            && runs_here(ctx, task)
            && task.leader_wallet.eq_ignore_ascii_case(&leader)
    }))
}

/// Whether this engine acts for `task`: paper and live tasks belong to their own mode.
fn runs_here(ctx: &CopySignalWorkerContext, task: &CopyTask) -> bool {
    match task.trade.run_mode {
        // Monitor tasks record their decision in every mode and never order.
        TaskRunMode::Monitor => true,
        mode => ctx.is_live == (mode == TaskRunMode::Live),
    }
}

/// Read the active tasks, however long the database is away.
async fn active_tasks(pool: &PgPool) -> Vec<CopyTask> {
    loop {
        match ExtendedCopyTaskRepo::list_active_tasks(pool).await {
            Ok(tasks) => return tasks,
            Err(error) => {
                tracing::error!(%error, "leader trade waits for the database");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// Look up the market of a leader trade and list the tasks that react to it.
async fn copies_of_signal(
    ctx: &CopySignalWorkerContext,
    signal: OrderFilledSignal,
    active_tasks: Vec<CopyTask>,
) -> VecDeque<WaitingCopy> {
    ctx.readiness.record_trade_poll_now();
    let leader_hex = signal.leader_wallet.to_lower_hex();
    let side_str = side_name(signal.side);
    let event_id = signal.copy_event_id();

    ctx.telemetry.emit(
        TelemetryEventType::LeaderSignal,
        "detection",
        json!({
            "event_id": event_id,
            "leader": leader_hex,
            "token_id": signal.token_id,
            "side": side_str,
            "size": signal.size.to_string(),
            "price": signal.price.to_string(),
            "provisional": signal.provisional,
        }),
    );

    let matched_tasks: Vec<CopyTask> = active_tasks
        .into_iter()
        .filter(|t| {
            // Pending fills exist for Flash only; Standard acts on the mined twin.
            if signal.provisional && t.trade.detection_mode != TaskDetectionMode::Lightning {
                return false;
            }
            t.leader_wallet.eq_ignore_ascii_case(&leader_hex)
        })
        .collect();

    if signal.provisional && matched_tasks.is_empty() {
        return VecDeque::new();
    }

    // enrich market metadata & leader cash/positions once per leader signal off the WS loop!
    let enriched = enrich(ctx, &signal, &matched_tasks).await;

    // The markets of these fills are kept subscribed, so only settled fills count.
    if !signal.provisional {
        let _ = record_leader_signal(&ctx.pool, &signal, &enriched, &event_id, side_str).await;
    }

    let (signal, enriched) = (Arc::new(signal), Arc::new(enriched));
    let copies: VecDeque<WaitingCopy> = matched_tasks
        .into_iter()
        .filter(|task| runs_here(ctx, task))
        .map(|task| WaitingCopy {
            task,
            signal: Arc::clone(&signal),
            enriched: Arc::clone(&enriched),
            event_id: event_id.clone(),
            since: Instant::now(),
            next_try: Instant::now(),
            pause: WAITING_RETRY,
        })
        .collect();
    if copies.is_empty() {
        acknowledge(ctx, &signal);
    }
    copies
}

/// Look up the market of a leader trade, and what the sizing of `tasks` needs of the leader.
async fn enrich(
    ctx: &CopySignalWorkerContext,
    signal: &OrderFilledSignal,
    tasks: &[CopyTask],
) -> EnrichedEventFields {
    let condition_id = Some(signal.condition_id.as_str()).filter(|cid| !cid.trim().is_empty());
    ctx.event_enricher
        .enrich_for_tasks(
            &signal.leader_wallet.to_lower_hex(),
            &signal.token_id,
            condition_id,
            signal.side,
            tasks,
            Utc::now(),
            false,
            false,
        )
        .await
}

/// Until here a restart sends the signal again; the order intent keeps that harmless.
fn acknowledge(ctx: &CopySignalWorkerContext, signal: &OrderFilledSignal) {
    if let Err(error) = ctx.detection_state.lock().mark_delivered(signal) {
        tracing::warn!(%error, "copied signal could not be acknowledged");
    }
}

/// Try a copy once. If it cannot be decided yet, it goes to position `at` of `waiting`.
async fn run_copy(
    ctx: &CopySignalWorkerContext,
    mut copy: WaitingCopy,
    waiting: &mut VecDeque<WaitingCopy>,
    at: usize,
) {
    let step = evaluate_and_execute_for_task(
        ctx,
        &copy.task,
        &copy.signal,
        &copy.enriched,
        &copy.event_id,
        side_name(copy.signal.side),
    )
    .await;
    let failure = match step {
        Ok(CopyStep::Done) => None,
        // The database was away. An order that did leave is recognized by its intent.
        Ok(CopyStep::Busy | CopyStep::Unavailable) | Err(BotError::Storage(_))
            if copy.since.elapsed() < WAITING_LIMIT =>
        {
            copy.next_try = Instant::now() + copy.pause;
            copy.pause = match step {
                Ok(CopyStep::Unavailable) => (copy.pause * 2).min(WAITING_RETRY_MAX),
                _ => WAITING_RETRY,
            };
            waiting.insert(at, copy);
            return;
        }
        Ok(CopyStep::Busy) => Some("an earlier order has no result".to_owned()),
        Ok(CopyStep::Unavailable) => Some("the market or its price is unknown".to_owned()),
        Err(error) => Some(error.to_string()),
    };
    if let Some(error) = failure {
        tracing::error!(task_id = %copy.task.task_id, %error, "leader trade not copied");
        ctx.telemetry.emit(
            TelemetryEventType::TradeFailure,
            "policy_runtime",
            json!({"task_id": copy.task.task_id, "error": error}),
        );
    }
    finish_copy(ctx, &copy);
}

/// Acknowledge the leader trade with its last copy. Every other copy, waiting or not started yet,
/// still holds the signal.
fn finish_copy(ctx: &CopySignalWorkerContext, copy: &WaitingCopy) {
    if Arc::strong_count(&copy.signal) == 1 {
        acknowledge(ctx, &copy.signal);
    }
}

const fn side_name(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    }
}

/// When the leader traded: the time of the block, if it is known.
fn leader_trade_time(signal: &OrderFilledSignal) -> Option<DateTime<Utc>> {
    let seconds = i64::try_from(signal.event_ts?).ok().filter(|ts| *ts > 0)?;
    if seconds > 10_000_000_000 {
        DateTime::from_timestamp_millis(seconds)
    } else {
        DateTime::from_timestamp(seconds, 0)
    }
}

async fn record_leader_signal(
    pool: &PgPool,
    signal: &OrderFilledSignal,
    enriched: &EnrichedEventFields,
    event_id: &str,
    side_str: &str,
) -> BotResult<()> {
    let leader_hex = signal.leader_wallet.to_lower_hex();
    let cid = if !enriched.condition_id.trim().is_empty() {
        enriched.condition_id.trim().to_owned()
    } else if !signal.condition_id.trim().is_empty() {
        signal.condition_id.trim().to_owned()
    } else {
        format!("cond:{}", signal.token_id)
    };
    let tx_hash_lc = signal.tx_hash.trim().to_ascii_lowercase();
    if tx_hash_lc.len() != 66 || !tx_hash_lc.starts_with("0x") {
        return Ok(());
    }
    let block_hash_lc = if signal.block_hash.len() == 66 && signal.block_hash.starts_with("0x") {
        signal.block_hash.to_ascii_lowercase()
    } else {
        String::new()
    };
    let log_idx = i64::try_from(signal.log_index.unwrap_or(0)).unwrap_or(0);
    let block_num = signal.block_number.and_then(|n| i64::try_from(n).ok());
    let market_title_opt = {
        let t = enriched.market_title.trim();
        if t.is_empty() {
            None
        } else {
            Some(t.chars().take(300).collect::<String>())
        }
    };
    let outcome_opt = {
        let o = enriched.outcome_label.trim();
        if o.is_empty() {
            None
        } else {
            Some(o.chars().take(120).collect::<String>())
        }
    };
    let market_status = if enriched.market_is_resolved {
        "resolved"
    } else if enriched.market_is_expired {
        "closed"
    } else {
        "open"
    };
    let _ = sqlx::query(
        "INSERT INTO leader_signals (
             signal_id, leader_wallet, condition_id, token_id, side, size, price,
             tx_hash, log_index, block_number, block_hash, observed_at,
             market_title, outcome, market_status
         ) VALUES (
             $1, $2, $3, $4, $5, $6::numeric, $7::numeric,
             $8, $9, $10, $11, NOW(),
             $12, $13, $14
         )
         ON CONFLICT DO NOTHING",
    )
    .bind(event_id)
    .bind(&leader_hex)
    .bind(&cid)
    .bind(&signal.token_id)
    .bind(side_str)
    .bind(signal.size.to_string())
    .bind(signal.price.to_string())
    .bind(&tx_hash_lc)
    .bind(log_idx)
    .bind(block_num)
    .bind(&block_hash_lc)
    .bind(market_title_opt.as_deref())
    .bind(outcome_opt.as_deref())
    .bind(market_status)
    .execute(pool)
    .await;
    Ok(())
}

/// The wallet this bot trades from.
#[derive(Clone)]
pub(crate) struct OrderOwner {
    /// Deposit wallet that holds the money.
    pub funder: Option<EvmAddress>,
    /// Wallet whose key signs.
    pub signer: Option<EvmAddress>,
    pub lease: Arc<Mutex<Option<AccountOwnerLease>>>,
}

/// Reason reported when nobody is proven to own the wallet an order would trade from.
pub(crate) const OWNER_UNAVAILABLE: &str = "account_owner_unavailable";

/// Whether a live order of `follower` has a proven owner.
///
/// That is its own running account, or the operator's wallet itself. An account without a runtime
/// must never trade through the wallet of the operator.
/// Whether live orders of `follower` belong to the wallet of this bot and its lease is active.
pub(crate) fn has_order_owner(
    follower: &str,
    operator: Option<EvmAddress>,
    operator_lease: &Mutex<Option<AccountOwnerLease>>,
) -> bool {
    operator.is_some_and(|wallet| wallet.to_lower_hex() == follower)
        && operator_lease
            .lock()
            .as_ref()
            .is_some_and(|lease| lease.phase == "active")
}

async fn evaluate_and_execute_for_task(
    ctx: &CopySignalWorkerContext,
    task: &CopyTask,
    signal: &OrderFilledSignal,
    enriched: &EnrichedEventFields,
    event_id: &str,
    side_str: &str,
) -> BotResult<CopyStep> {
    let now = Utc::now();
    let follower_user = resolve_follower_user_id(&task.follower_account, ctx.default_funder);
    if ctx.is_live
        && task.trade.run_mode != TaskRunMode::Monitor
        && !has_order_owner(&follower_user, ctx.default_funder, &ctx.held_lease)
    {
        ctx.telemetry.emit(
            TelemetryEventType::TradeSkip,
            "policy_runtime",
            json!({"task_id": task.task_id, "reason": OWNER_UNAVAILABLE}),
        );
        return Ok(CopyStep::Done);
    }
    let is_buy = signal.side == OrderSide::Buy;
    // A late exit is better than none, a late entry follows a price that is gone.
    let oldest_buy = ctx.cfg.u64_at(&["execution", "max_buy_delay_seconds"], 120);
    let oldest_buy = i64::try_from(oldest_buy).unwrap_or(i64::MAX);
    if is_buy && leader_trade_time(signal).is_some_and(|at| (now - at).num_seconds() > oldest_buy) {
        tracing::warn!(task_id = %task.task_id, event_id, "leader buy is too old to copy");
        ctx.telemetry.emit(
            TelemetryEventType::TradeSkip,
            "policy_runtime",
            json!({"task_id": task.task_id, "reason": "leader_trade_too_old"}),
        );
        return Ok(CopyStep::Done);
    }
    let resolved_cid = enriched.condition_id.clone();
    if resolved_cid.is_empty() {
        return Ok(CopyStep::Unavailable);
    }
    let scope = PositionScope {
        user_id: follower_user.clone(),
        condition_id: resolved_cid.clone(),
        token_id: signal.token_id.clone(),
    };
    if task.trade.run_mode != TaskRunMode::Monitor && ctx.intent_registry.is_busy(&scope) {
        return Ok(CopyStep::Busy);
    }

    let quote_snap = ctx
        .market_service
        .get_or_fallback_executable_quote(&signal.token_id, Some(&resolved_cid))
        .await
        .ok();
    let tick_snap = ctx
        .market_service
        .get_or_hydrate_tick(&signal.token_id, &resolved_cid)
        .await
        .ok();

    let signal_observed_at = signal_observation_timestamp(signal, now);
    let leader_hex = signal.leader_wallet.to_lower_hex();

    // A sell needs a buyer and nothing else, so it also has a price while nobody offers shares.
    let exec_ref_price = if is_buy {
        quote_snap.as_ref().map(|q| q.best_ask)
    } else {
        ctx.market_service.best_bid(&signal.token_id)
    };
    let exec_quote = quote_snap.as_ref().map(|q| ExecutableQuote {
        best_bid: q.best_bid,
        best_ask: q.best_ask,
        observed_at: now,
    });
    let tick_size_opt = tick_snap.as_ref().map(|t| t.tick_size);

    let confirmed = !signal.provisional
        && matches!(
            signal.confidence,
            DetectionConfidence::MinedAuthoritative | DetectionConfidence::ConfirmedFinal
        );

    let source_trade = SourceTrade {
        event_id: event_id.to_owned(),
        leader_wallet: leader_hex.clone(),
        market_id: resolved_cid.clone(),
        token_id: signal.token_id.clone(),
        outcome_label: enriched.outcome_label.clone(),
        side: side_str.to_owned(),
        kind: "order_filled".to_owned(),
        price: signal.price,
        shares: signal.size,
        notional_usdc: signal.usdc_size,
        confirmed,
        observed_at: signal_observed_at,
    };

    // An error here keeps the copy waiting: without these numbers no limit would hold.
    let spending =
        PositionLedger::task_spending(&ctx.pool, &follower_user, &task.task_id, &resolved_cid, now)
            .await?;
    for (market, at) in [
        ("", spending.last_entry_at),
        (resolved_cid.as_str(), spending.last_market_entry_at),
    ] {
        if let Some(at) = at {
            ctx.policy_coordinator.cooldowns.record_entry(
                &task.follower_account,
                &task.task_id,
                market,
                at,
            );
        }
    }

    let available_usdc = query_follower_available_usdc(&ctx.pool, &follower_user, &ctx.cfg).await?;
    // Only what this task bought: the wallet may hold shares of the user or of another leader.
    let owned_shares = PositionLedger::task_shares(
        &ctx.pool,
        &follower_user,
        &task.task_id,
        &resolved_cid,
        &signal.token_id,
    )
    .await?
    .min(
        query_follower_owned_shares(&ctx.pool, &follower_user, &resolved_cid, &signal.token_id)
            .await?,
    );

    let admission_ctx = TaskAdmissionContext {
        now,
        action: side_str.to_owned(),
        outcome_label: enriched.outcome_label.clone(),
        leader_trade_notional: signal.usdc_size,
        leader_price: signal.price,
        market_id: resolved_cid.clone(),
        market_title: enriched.market_title.clone(),
        category: enriched.category.clone(),
        token_symbol: enriched.token_symbol.clone(),
        timeframe: enriched.market_timeframe.clone(),
        liquidity_usdc: enriched.market_liquidity_usdc,
        volume_24h_usdc: enriched.market_volume_24h_usdc,
        days_until_close: enriched.days_until_close,
        expired_unresolved: enriched.market_is_expired && !enriched.market_is_resolved,
        sports_market_type: enriched.sports_market_type.clone(),
        spent_total_usdc: spending.total_usdc,
        spent_daily_usdc: spending.daily_usdc,
        spent_market_usdc: spending.market_usdc,
        has_task_market_entry: spending.entered_market,
        has_global_market_entry: spending.account_in_market,
        has_sports_type_entry: false,
        proposed_notional: Decimal::ZERO,
    };

    let mut sizing_req =
        CopySizingRequest::new_buy(leader_hex.clone(), signal.usdc_size, available_usdc);
    sizing_req.side = side_str.to_owned();
    sizing_req.decision_at = Some(now);
    if task.sizing.mode == TaskSizingMode::PortfolioWeighted {
        // The weight of the leader is a target at current prices, so only what is missing to it
        // is bought. Without a price the shares count at cost.
        let holdings =
            PositionLedger::task_holdings(&ctx.pool, &follower_user, &task.task_id, &resolved_cid)
                .await?;
        sizing_req.follower_market_exposure = holdings
            .outcomes
            .iter()
            .map(|(token_id, shares, cost)| {
                let price = ctx.market_service.current_price(token_id);
                price.map_or(*cost, |price| *shares * price)
            })
            .sum::<Decimal>()
            + holdings.open_buys_usdc;
    }
    if let Some(leader_bal) = enriched.leader_pusd_balance {
        sizing_req.leader_pusd_balance = Some(leader_bal);
        sizing_req.leader_snapshot_as_of = enriched.leader_snapshot_as_of.or(Some(now));
        sizing_req.leader_snapshot_source = enriched
            .leader_snapshot_source
            .clone()
            .unwrap_or_else(|| "provider_rpc".to_owned());
    } else if let Some(leader_bal) = query_leader_pusd_balance(&ctx.pool, &leader_hex).await {
        sizing_req.leader_pusd_balance = Some(leader_bal);
        sizing_req.leader_snapshot_as_of = Some(now);
        sizing_req.leader_snapshot_source = "postgres_snapshot".to_owned();
    }
    if let Some(w) = enriched.leader_market_weight {
        sizing_req.leader_market_weight = Some(w);
        if sizing_req.leader_snapshot_as_of.is_none() {
            sizing_req.leader_snapshot_as_of = enriched.leader_snapshot_as_of.or(Some(now));
        }
        if sizing_req.leader_snapshot_source.is_empty() {
            sizing_req.leader_snapshot_source = enriched
                .leader_snapshot_source
                .clone()
                .unwrap_or_else(|| "data_api".to_owned());
        }
    }

    if side_str == "BUY"
        && let Ok(locked_tasks) = ReentryLocksRepo::list_locked_tasks_for_scope(
            &ctx.pool,
            &follower_user,
            &leader_hex,
            &resolved_cid,
        )
        .await
    {
        ctx.policy_coordinator.locks.replace_scope_locks(
            &task.follower_account,
            &leader_hex,
            &resolved_cid,
            &locked_tasks,
        );
    }

    let decision = ctx.policy_coordinator.process(
        task,
        &source_trade,
        &admission_ctx,
        Some(&sizing_req),
        exec_ref_price,
        tick_size_opt,
        exec_quote,
    )?;

    ctx.telemetry.emit(
        TelemetryEventType::TaskDecision,
        "policy_runtime",
        json!({
            "task_id": task.task_id,
            "decision_id": decision.decision_id,
            "allowed": decision.allowed,
            "stage": decision.stage.as_str(),
            "reason": decision.reason,
            "run_mode": task.trade.run_mode.as_str(),
        }),
    );

    // Durably persist full canonical decision evidence into PostgreSQL `copy_task_decisions`
    // (preserving policy_snapshot, input_identity, and detail for audit/replay).
    let ev = &decision.evidence;
    if ev.decision_id.len() == 64 && ev.policy_hash.len() == 64 && ev.input_hash.len() == 64 {
        let action_norm = match ev.action.as_str() {
            "BUY" | "SELL" | "NONE" => ev.action.as_str(),
            _ => "NONE",
        };
        let detail_json = Value::Object(
            ev.detail
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let policy_snap = if ev.policy_snapshot.is_object() {
            ev.policy_snapshot.clone()
        } else {
            json!({})
        };
        let input_ident = if ev.input_identity.is_object() {
            ev.input_identity.clone()
        } else {
            json!({})
        };
        let _ = sqlx::query(
            "INSERT INTO copy_task_decisions (
                 decision_id, task_id, task_revision, policy_hash, input_hash,
                 stage, action, allowed, reason_code, decided_at,
                 market_id, outcome_label, policy_snapshot, input_identity, detail
             ) VALUES (
                 $1, $2, $3, $4, $5,
                 $6, $7, $8, $9, $10,
                 $11, $12, $13, $14, $15
             )
             ON CONFLICT (decision_id) DO NOTHING",
        )
        .bind(&ev.decision_id)
        .bind(&ev.task_id)
        .bind(ev.task_revision.max(1))
        .bind(&ev.policy_hash)
        .bind(&ev.input_hash)
        .bind(ev.stage.as_str())
        .bind(action_norm)
        .bind(ev.allowed)
        .bind(&ev.reason_code)
        .bind(ev.decided_at)
        .bind(ev.market_id.as_deref())
        .bind(ev.outcome_label.as_deref())
        .bind(policy_snap)
        .bind(input_ident)
        .bind(detail_json)
        .execute(&*ctx.pool)
        .await;
    }

    // Monitor-mode tasks record full decision evidence & telemetry without placing any orders.
    if task.trade.run_mode == TaskRunMode::Monitor {
        return Ok(CopyStep::Done);
    }

    if !decision.allowed {
        ctx.telemetry.emit(
            TelemetryEventType::TradeSkip,
            "policy_runtime",
            json!({
                "task_id": task.task_id,
                "reason": decision.reason,
            }),
        );
        return Ok(CopyStep::Done);
    }

    let Some(envelope) = decision.envelope else {
        return Ok(CopyStep::Done);
    };

    // Last look before the order: the settlement may have failed while the signal was queued,
    // enriched or evaluated. A copy that was already submitted is not unwound.
    if signal.provisional && ctx.positions.has_failed(&signal.tx_hash) {
        ctx.telemetry.emit(
            TelemetryEventType::TradeSkip,
            "detection",
            json!({
                "task_id": task.task_id,
                "reason": "leader_settlement_failed",
            }),
        );
        return Ok(CopyStep::Done);
    }

    let (
        target_coordinator,
        lease_opt,
        canonical_acct_opt,
        grant_id_opt,
        grant_rev,
        maker_address,
        owner_address,
        target_rec_notify,
    ) = {
        let l = ctx
            .held_lease
            .lock()
            .clone()
            .filter(|l| l.phase == "active");
        let cid = l.as_ref().map(|x| x.canonical_account_id);
        let m = EvmAddress::from_str(&follower_user)
            .ok()
            .or(ctx.default_funder)
            .unwrap_or(EvmAddress::ZERO);
        let o = ctx.default_owner.unwrap_or(m);
        (
            Arc::clone(&ctx.execution_coordinator),
            l,
            cid,
            None,
            1,
            m,
            o,
            Arc::clone(&ctx.reconcile_notify),
        )
    };

    let exec_side = if envelope.reaction.action == "SELL" {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let venue_order_type = match envelope.entry_price.order_type.as_str() {
        "GTC" => VenueOrderType::GTC,
        "GTD" => VenueOrderType::GTD,
        "FOK" => VenueOrderType::FOK,
        _ => VenueOrderType::FAK,
    };

    let (requested_notional, requested_shares) = match exec_side {
        OrderSide::Buy => (envelope.effective_notional, None),
        OrderSide::Sell => {
            let share = match signal.leader_sell_fraction {
                Some(fraction) => owned_shares * fraction,
                None => signal.size,
            };
            let smallest = tick_snap
                .as_ref()
                .map_or(Decimal::ZERO, |t| t.min_order_size);
            let Some(shares) = sellable_shares(share, owned_shares, smallest) else {
                // Without any shares this is a trade the task did not copy; nothing to report.
                if owned_shares > Decimal::ZERO {
                    tracing::warn!(
                        task_id = %task.task_id, token_id = %signal.token_id, %owned_shares,
                        "leader sold, but the task holds too little for an order"
                    );
                }
                ctx.telemetry.emit(
                    TelemetryEventType::TradeSkip,
                    "policy_runtime",
                    json!({"task_id": task.task_id, "reason": "nothing_to_sell"}),
                );
                return Ok(CopyStep::Done);
            };
            (None, Some(shares))
        }
    };

    let exec_req = CopyOrderExecutionRequest {
        user_id: follower_user,
        canonical_account_id: canonical_acct_opt,
        grant_id: grant_id_opt,
        grant_revision: grant_rev,
        stop_generation: 0,
        task_id: task.task_id.clone(),
        task_revision: u64::try_from(task.version.max(1)).unwrap_or(1),
        leader_wallet: signal.leader_wallet,
        condition_id: resolved_cid,
        token_id: signal.token_id.clone(),
        side: exec_side,
        reason: match exec_side {
            OrderSide::Buy => IntentReason::CopyBuy,
            OrderSide::Sell => IntentReason::CopySell,
        },
        purpose: SubmissionPurpose::Standard,
        source_event_id: event_id.to_owned(),
        promotion_id: String::new(),
        maker_address,
        owner_address,
        requested_notional_usdc: requested_notional,
        requested_shares,
        price_limit_override: envelope.entry_price.limit_price,
        max_slippage_bps: 200,
        available_balance_usdc: available_usdc,
        owned_shares,
        order_type: venue_order_type,
        post_only: envelope.entry_price.post_only,
        builder_bytes32: Bytes32::ZERO,
        venue_fee_evidence: None,
        builder_fee_evidence: None,
        owner_lease: lease_opt,
        protective_exit_link: None,
        live: ctx.is_live,
        now,
    };

    match target_coordinator.execute_copy_order(&exec_req).await {
        Ok(CopyOrderExecutionOutcome::SubmittedUnconfirmed {
            venue_order_id,
            idempotency_key,
            presign_hit,
            ..
        }) => {
            ctx.readiness.record_order_submitted();
            ctx.readiness.record_signing("success");
            // Note: paper-mode `follower_fill_observed` evidence is exported from
            // `VenueReconciler` with actual confirmed fill quantity and price.
            ctx.telemetry.emit(
                TelemetryEventType::TradeSubmitted,
                "execution_coordinator",
                json!({
                    "task_id": task.task_id,
                    "idempotency_key": idempotency_key,
                    "venue_order_id": venue_order_id,
                    "presign_hit": presign_hit,
                }),
            );
            target_rec_notify.notify_one();
        }
        Ok(CopyOrderExecutionOutcome::AmbiguousPendingRecovery {
            idempotency_key,
            error_detail,
            ..
        }) => {
            ctx.telemetry.emit(
                TelemetryEventType::AmbiguousOrder,
                "execution_coordinator",
                json!({
                    "task_id": task.task_id,
                    "idempotency_key": idempotency_key,
                    "detail": error_detail,
                }),
            );
            target_rec_notify.notify_one();
        }
        Ok(CopyOrderExecutionOutcome::Rejected {
            idempotency_key,
            reason,
            ..
        }) => {
            tracing::warn!(task_id = %task.task_id, %reason, "the exchange refused the copy");
            ctx.telemetry.emit(
                TelemetryEventType::TradeSkip,
                "execution_coordinator",
                json!({
                    "task_id": task.task_id,
                    "idempotency_key": idempotency_key,
                    "reason": reason,
                }),
            );
        }
        Err(err @ BotError::Storage(_)) => return Err(err),
        // A price or the cash is unknown for a moment. Nothing was sent, so the copy is tried
        // again; a buy until it is too old.
        Err(BotError::TickSizeUnavailable(_)) => return Ok(CopyStep::Unavailable),
        Err(BotError::Risk(reason)) if is_missing_evidence(&reason) => {
            return Ok(CopyStep::Unavailable);
        }
        Err(err) => {
            tracing::warn!(task_id = %task.task_id, error = %err, "leader trade not copied");
            ctx.telemetry.emit(
                TelemetryEventType::TradeFailure,
                "execution_coordinator",
                json!({
                    "task_id": task.task_id,
                    "error": err.to_string(),
                }),
            );
        }
    }

    Ok(CopyStep::Done)
}

/// Whether an order was refused only because a book or the cash could not be read just then.
fn is_missing_evidence(reason: &str) -> bool {
    reason == CASH_UNCERTAIN
        || reason == "account_loss_liquidation_valuation_unavailable"
        || reason.starts_with("market_quote_unavailable:")
}

/// Shares to sell for an exit of `share` out of `owned`, given the smallest order of the market.
///
/// The exchange refuses small orders. A part below the minimum is rounded up to it, and a rest
/// that could never be sold again goes along.
fn sellable_shares(share: Decimal, owned: Decimal, smallest: Decimal) -> Option<Decimal> {
    if owned < smallest || owned <= Decimal::ZERO || share <= Decimal::ZERO {
        return None;
    }
    let part = share.max(smallest).min(owned);
    Some(if owned - part < smallest { owned } else { part })
}

pub(crate) fn resolve_follower_user_id(
    task_follower: &str,
    default_funder: Option<EvmAddress>,
) -> String {
    let trimmed = task_follower.trim();
    if !trimmed.is_empty() && trimmed != "default" {
        return trimmed.to_ascii_lowercase();
    }
    default_funder
        .map(|a| a.to_lower_hex())
        .unwrap_or_else(|| "default".to_owned())
}

async fn query_follower_available_usdc(
    pool: &PgPool,
    follower_user: &str,
    cfg: &AppConfig,
) -> BotResult<Decimal> {
    if cfg.trading_mode() == "paper" {
        let bankroll = cfg.decimal_at(&["paper", "initial_bankroll_usdc"], Decimal::from(1_000));
        return PositionLedger::paper_cash(pool, follower_user, bankroll).await;
    }
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| BotError::Storage(format!("read available cash: {e}")))?;
    let account: Option<Uuid> = sqlx::query_scalar(
        "SELECT canonical_account_id FROM trade_accounts
         WHERE LOWER(funding_address) = LOWER($1) OR LOWER(financial_scope) = LOWER($1)
         LIMIT 1",
    )
    .bind(follower_user)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| BotError::Storage(format!("read available cash: {e}")))?;
    let cash = match account {
        Some(account) => SettledCash::read(&mut conn, account).await?,
        None => None,
    };
    // Without a reading there is nothing to spend.
    Ok(cash.map_or(Decimal::ZERO, |cash| cash.current_usdc()))
}

async fn query_leader_pusd_balance(pool: &PgPool, leader_wallet_lc: &str) -> Option<Decimal> {
    let val_opt: Option<Value> = sqlx::query_scalar(
        "SELECT data_json
         FROM user_positions
         WHERE LOWER(wallet_address) = LOWER($1)
         ORDER BY updated_at DESC
         LIMIT 1",
    )
    .bind(leader_wallet_lc)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();

    if let Some(v) = val_opt
        && let Some(bal_s) = v
            .get("pusd_balance")
            .or_else(|| v.get("portfolio_value_usdc"))
            .and_then(Value::as_str)
        && let Ok(d) = Decimal::from_str(bal_s)
        && d > Decimal::ZERO
    {
        return Some(d);
    }
    None
}

pub(crate) async fn query_follower_owned_shares(
    pool: &PgPool,
    follower_user: &str,
    condition_id: &str,
    token_id: &str,
) -> BotResult<Decimal> {
    let sz_opt: Option<String> = sqlx::query_scalar(
        "SELECT size_tokens::text
         FROM positions
         WHERE LOWER(user_id) = LOWER($1)
           AND condition_id = $2
           AND token_id = $3
         LIMIT 1",
    )
    .bind(follower_user)
    .bind(condition_id)
    .bind(token_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| BotError::Storage(format!("read position: {e}")))?;

    Ok(sz_opt
        .and_then(|s| Decimal::from_str(&s).ok())
        .unwrap_or(Decimal::ZERO))
}

async fn collect_users_with_pending_orders(
    pool: &PgPool,
    default_funder: Option<EvmAddress>,
) -> BotResult<Vec<String>> {
    let mut users = BTreeSet::new();
    if let Some(f) = default_funder {
        users.insert(f.to_lower_hex());
    }
    let rows = sqlx::query(
        "SELECT DISTINCT user_id
         FROM orders
         WHERE status NOT IN (
             'filled', 'filled_reconciled', 'trade_confirmed', 'confirmed',
             'cancelled', 'canceled', 'expired', 'rejected',
             'confirmed_absent', 'auto_released_ambiguous',
             'terminal_failed', 'submission_failed'
         )
         LIMIT 50",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| BotError::Storage(format!("collect pending order users failed: {e}")))?;

    for r in rows {
        let uid: String = r.get("user_id");
        if !uid.trim().is_empty() {
            users.insert(uid);
        }
    }
    Ok(users.into_iter().collect())
}

/// Extract the signal's original observation timestamp preserved through queuing, falling back to
/// `signal.event_ts` (handling both Unix seconds and milliseconds) and finally `fallback`.
fn signal_observation_timestamp(
    signal: &OrderFilledSignal,
    fallback: DateTime<Utc>,
) -> DateTime<Utc> {
    if let Some(obs) = signal.observed_at {
        return obs;
    }
    if let Some(ts) = signal.event_ts
        && ts > 0
        && let Ok(ts_i64) = i64::try_from(ts)
    {
        if ts > 10_000_000_000 {
            if let Some(dt) = DateTime::<Utc>::from_timestamp_millis(ts_i64) {
                return dt;
            }
        } else if let Some(dt) = DateTime::<Utc>::from_timestamp(ts_i64, 0) {
            return dt;
        }
    }
    fallback
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The exchange refuses orders below 5 shares, and a rest below 5 could never be sold.
    #[test]
    fn an_exit_leaves_nothing_behind_that_cannot_be_sold() {
        let sell = |share: i64, owned: i64| {
            sellable_shares(Decimal::from(share), Decimal::from(owned), Decimal::from(5))
                .map(|shares| shares.to_string())
        };
        assert_eq!(sell(10, 20).as_deref(), Some("10"));
        assert_eq!(sell(2, 20).as_deref(), Some("5"), "rounded up to an order");
        assert_eq!(sell(17, 20).as_deref(), Some("20"), "3 would be left");
        assert_eq!(sell(2, 8).as_deref(), Some("8"));
        assert_eq!(sell(30, 20).as_deref(), Some("20"));
        assert_eq!(sell(4, 4), None, "too small to sell at all");
        assert_eq!(sell(0, 20), None);
    }

    #[test]
    fn the_entry_switch_keeps_protective_exits_and_the_app_switch_stops_everything() {
        for (section, standard, protective) in [
            ("none", true, true),
            ("execution", false, true),
            ("app", false, false),
        ] {
            let cfg = AppConfig::from_json(json!({ section: { "kill_switch": true } }));
            let permissions = TradingPermissionService::default();
            let stop = configured_stop(&cfg);
            permissions
                .apply_state(stop.is_some(), stop.unwrap_or_default(), 1)
                .expect("apply");
            let allowed = |purpose| permissions.allows_dispatch(purpose);
            assert_eq!(allowed(SubmissionPurpose::Standard), standard, "{section}");
            assert_eq!(
                allowed(SubmissionPurpose::ProtectiveExit),
                protective,
                "{section}"
            );
        }
    }
}
