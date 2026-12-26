//! Copy policy, sizing, protective exits, risk limits and the leader profile.

use std::collections::BTreeMap;

use chrono::{Duration, NaiveTime, TimeZone, Utc};
use pmcopy_engine::discovery::{
    ProfileClosedPositionRow, ProfileTradeRow, STRATEGY_FEATURE_KEYS, StrategyArchetype,
    StrategyProfiler,
};
use pmcopy_engine::market_data::store::DepthLevel;
use pmcopy_engine::policy::codecs::{
    CopyTaskCodec, RiskLotCodec, protective_policy_fingerprint, task_policy_fingerprint,
};
use pmcopy_engine::policy::domain::{
    CopyTask, SourceTrade, TaskAdmissionContext, TaskCooldownPolicy, TaskDetectionMode,
    TaskPricePolicy, TaskRunMode, TaskSchedule, TaskSpendPolicy, TaskTriggerPolicy,
};
use pmcopy_engine::policy::protective::{
    DurableRiskLot, FillRiskLot, LayeredLevel, PendingLayerExit, ProtectiveExitEngine,
    ProtectiveLotExitFill, ProtectiveRiskPolicy, RiskLotExitReducer, RiskLotStatus,
};
use pmcopy_engine::policy::runtime::{
    CopyTaskRuntimeCoordinator, DecisionEvidenceFactory, DecisionStage,
};
use pmcopy_engine::policy::sizing_v5::{CopySizingEngine, CopySizingPolicy, CopySizingRequest};
use pmcopy_engine::risk::{
    AccountAdmissionSnapshot, AccountLossPolicy, AccountLossState, AccountRiskAdmission,
    ActiveLotSellClaim, CircuitBreaker, CircuitState, FullRiskExitArbitrator,
    LiquidationMarkPolicy, NewBuyLossAuthority, SubmissionPurpose, TradingPermissionService,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

#[test]
fn golden_copy_task_codec_fingerprints_and_sizing_v5_all_7_modes_match_python() {
    let raw = std::fs::read_to_string("tests/fixtures/golden_vectors.json")
        .expect("read golden_vectors.json");
    let root: Value = serde_json::from_str(&raw).expect("parse golden_vectors.json");
    let cp = &root["copy_policy"];
    let uups_wallet = root["crypto"]["create2_uups_wallet"]
        .as_str()
        .unwrap()
        .to_ascii_lowercase();
    let leader_addr = "0x7777777777777777777777777777777777777777";

    let mut task = CopyTask::new_default("task-vec-1", "Alpha Scalper", leader_addr, &uups_wallet);
    task.trigger = TaskTriggerPolicy {
        enabled: true,
        min_notional: Decimal::from(5),
        max_notional: Decimal::from(5000),
    };
    task.spend = TaskSpendPolicy {
        enabled: true,
        max_total: Decimal::from(1000),
        max_daily: Decimal::from(250),
        max_per_market: Decimal::from(100),
        one_entry_per_market: true,
        global_one_entry_per_market: false,
        one_entry_per_sports_type: false,
    };
    task.price = TaskPricePolicy {
        enabled: true,
        min_price: Decimal::from_str_exact("0.15").unwrap(),
        max_price: Decimal::from_str_exact("0.85").unwrap(),
        max_slippage_percent: Decimal::from_str_exact("2.5").unwrap(),
        ..TaskPricePolicy::default()
    };
    task.schedule = TaskSchedule::new(
        true,
        "UTC",
        NaiveTime::from_hms_opt(8, 0, 0).unwrap(),
        NaiveTime::from_hms_opt(22, 0, 0).unwrap(),
        Some(vec![1, 2, 3, 4, 5]),
    )
    .unwrap();
    task.cooldown = TaskCooldownPolicy {
        enabled: true,
        market_seconds: 60,
        task_seconds: 15,
    };
    task.protective_risk = ProtectiveRiskPolicy {
        enabled: true,
        stop_loss_percent: Some(Decimal::from(15)),
        stop_loss_price: None,
        take_profit_percent: Some(Decimal::from(30)),
        take_profit_price: None,
        trailing_stop_percent: Some(Decimal::from(10)),
        layered_stop_loss: Vec::new(),
        layered_take_profit: Vec::new(),
        trailing_activation_gain_percent: Some(Decimal::from(12)),
        policy_schema_version: 2,
    };

    let encoded = CopyTaskCodec.encode_configuration(&task);
    assert_eq!(encoded, cp["encoded_configuration"].as_str().unwrap());
    assert_eq!(
        task_policy_fingerprint(&task),
        cp["task_policy_fingerprint"].as_str().unwrap()
    );
    assert_eq!(
        protective_policy_fingerprint(&task.protective_risk),
        cp["protective_policy_fingerprint"].as_str().unwrap()
    );

    // Roundtrip `decode_row` and verify duplicate-key & unknown-field rejection!
    let row_val = json!({
        "task_id": "task-vec-1",
        "name": "Alpha Scalper",
        "leader_wallet": leader_addr,
        "follower_account": uups_wallet,
        "status": "active",
        "monitoring_mode": "normal",
        "sizing_mode": "proportional",
        "version": 1,
        "notifications_muted": false,
        "configuration": encoded,
    });
    let decoded = CopyTaskCodec
        .decode_row(row_val.as_object().unwrap())
        .expect("decode_row");
    assert_eq!(
        task_policy_fingerprint(&decoded),
        cp["task_policy_fingerprint"].as_str().unwrap()
    );

    let dup_row = json!({
        "task_id": "task-vec-1",
        "name": "Alpha Scalper",
        "leader_wallet": leader_addr,
        "follower_account": uups_wallet,
        "status": "active",
        "monitoring_mode": "normal",
        "sizing_mode": "proportional",
        "version": 1,
        "notifications_muted": false,
        "configuration": "{\"trigger\":{\"enabled\":true,\"enabled\":false}}",
    });
    assert!(
        CopyTaskCodec
            .decode_row(dup_row.as_object().unwrap())
            .is_err()
    );

    let unknown_field_row = json!({
        "task_id": "task-vec-1",
        "name": "Alpha Scalper",
        "leader_wallet": leader_addr,
        "follower_account": uups_wallet,
        "status": "active",
        "monitoring_mode": "normal",
        "sizing_mode": "proportional",
        "version": 1,
        "notifications_muted": false,
        "configuration": {"unknown_top": {}},
    });
    assert!(
        CopyTaskCodec
            .decode_row(unknown_field_row.as_object().unwrap())
            .is_err()
    );

    // Verify all 7 V5 sizing modes against Python golden vectors!
    let now = datetime_from_iso(root["generated_at"].as_str().unwrap());
    let sizing_vecs = cp["sizing_v5"].as_array().unwrap();
    assert_eq!(sizing_vecs.len(), 7);

    for vec_entry in sizing_vecs {
        let mode = vec_entry["mode"].as_str().unwrap();
        let pol = CopySizingPolicy {
            mode: mode.to_owned(),
            percentage: Decimal::from_str_exact("10").unwrap(),
            fixed_amount: Decimal::from_str_exact("12.50").unwrap(),
            trade_multiplier: Decimal::from_str_exact("1.25").unwrap(),
            tiered_trade_multipliers: "50:1.0,200:1.5,1000:2.0".to_owned(),
            adaptive_basis: "trade_size".to_owned(),
            adaptive_min_percent: Decimal::from_str_exact("5").unwrap(),
            adaptive_max_percent: Decimal::from_str_exact("15").unwrap(),
            adaptive_threshold_usdc: Decimal::from_str_exact("500").unwrap(),
            buy_min_amount: Decimal::from_str_exact("2.0").unwrap(),
            buy_max_amount: Decimal::from_str_exact("50.0").unwrap(),
            max_position_pct: Decimal::from_str_exact("0.25").unwrap(),
            copyable_balance_percent: Decimal::from_str_exact("80").unwrap(),
            ..CopySizingPolicy::default()
        };
        let eng = CopySizingEngine::new(pol).expect("valid policy");
        assert_eq!(
            eng.policy_hash(),
            vec_entry["policy_hash"].as_str().unwrap(),
            "policy_hash mismatch in mode {mode}"
        );

        let mut req = CopySizingRequest::new_buy(
            leader_addr,
            Decimal::from_str_exact("250.00").unwrap(),
            Decimal::from_str_exact("1000.00").unwrap(),
        );
        req.leader_pusd_balance = Some(Decimal::from_str_exact("5000.00").unwrap());
        req.follower_market_exposure = Decimal::from_str_exact("20.00").unwrap();
        req.follower_reserved_notional = Decimal::from_str_exact("50.00").unwrap();
        req.leader_market_position_notional = Some(Decimal::from_str_exact("500.00").unwrap());
        req.leader_total_portfolio_notional = Some(Decimal::from_str_exact("5000.00").unwrap());
        req.current_open_positions = 2;
        req.leader_snapshot_as_of = Some(now - Duration::seconds(5));
        req.leader_snapshot_source = "rpc".to_owned();
        req.decision_at = Some(now);

        let res = eng.size(&req);
        assert_eq!(
            res.allowed,
            vec_entry["allowed"].as_bool().unwrap(),
            "allowed mismatch in mode {mode}"
        );
        assert_eq!(
            res.reason,
            vec_entry["reason"].as_str().unwrap(),
            "reason mismatch in mode {mode}"
        );
        assert_eq!(
            res.requested_notional.to_string(),
            vec_entry["requested_notional"].as_str().unwrap(),
            "requested_notional mismatch in mode {mode}"
        );
        assert_eq!(
            res.final_notional.to_string(),
            vec_entry["final_notional"].as_str().unwrap(),
            "final_notional mismatch in mode {mode}"
        );
    }
}

fn datetime_from_iso(s: &str) -> chrono::DateTime<Utc> {
    chrono::DateTime::parse_from_rfc3339(s)
        .unwrap()
        .with_timezone(&Utc)
}

#[test]
fn coordinator_10_stages_schedules_counter_trade_presets_and_duplicate_invariants() {
    let leader = "0x7777777777777777777777777777777777777777";
    let follower = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let mut task = CopyTask::new_default("task-rt-1", "Runtime Task", leader, follower);
    task.reaction.counter_trade = true;

    let now = Utc.with_ymd_and_hms(2026, 12, 7, 14, 0, 0).unwrap();
    let st = SourceTrade {
        event_id: "evt-1".into(),
        leader_wallet: leader.into(),
        market_id: "mkt-1".into(),
        token_id: "tok-1".into(),
        outcome_label: "YES".into(),
        side: "BUY".into(),
        kind: "trade".into(),
        price: Decimal::new(40, 2),
        shares: Decimal::from(100),
        notional_usdc: Decimal::from(40),
        confirmed: true,
        observed_at: now,
    };
    let adm_ctx = TaskAdmissionContext {
        now,
        action: "BUY".into(),
        outcome_label: "NO".into(),
        leader_trade_notional: Decimal::from(40),
        leader_price: Decimal::new(40, 2),
        market_id: "mkt-1".into(),
        market_title: "Will BTC cross 120k?".into(),
        category: "crypto".into(),
        token_symbol: "btc".into(),
        timeframe: "24h".into(),
        liquidity_usdc: Decimal::from(50_000),
        volume_24h_usdc: Decimal::from(100_000),
        days_until_close: Some(Decimal::from(3)),
        expired_unresolved: false,
        sports_market_type: String::new(),
        spent_total_usdc: Decimal::ZERO,
        spent_daily_usdc: Decimal::ZERO,
        spent_market_usdc: Decimal::ZERO,
        has_task_market_entry: false,
        has_global_market_entry: false,
        has_sports_type_entry: false,
        proposed_notional: Decimal::ZERO,
    };
    let mut sreq = CopySizingRequest::new_buy(leader, Decimal::from(200), Decimal::from(1000));
    sreq.leader_pusd_balance = Some(Decimal::from(2000));
    sreq.leader_snapshot_as_of = Some(now - Duration::seconds(2));
    sreq.decision_at = Some(now);

    let coord = CopyTaskRuntimeCoordinator::new(TaskRunMode::Paper);
    // Counter-trade without explicit opposite-token reference price MUST fail closed!
    let denied = coord
        .process(
            &task,
            &st,
            &adm_ctx,
            Some(&sreq),
            None,
            Some(Decimal::new(1, 2)),
            None,
        )
        .unwrap();
    assert!(!denied.allowed);
    assert_eq!(denied.stage, DecisionStage::EntryPrice);
    assert_eq!(denied.reason_code, "counter_trade_execution_price_missing");

    // With explicit opposite-token reference price `0.58`, passes all 10 stages!
    let passed = coord
        .process(
            &task,
            &st,
            &adm_ctx,
            Some(&sreq),
            Some(Decimal::new(58, 2)),
            Some(Decimal::new(1, 2)),
            None,
        )
        .unwrap();
    assert!(passed.allowed);
    let env = passed.envelope.unwrap();
    assert_eq!(env.reaction.outcome_label, "NO");
    assert_eq!(
        env.effective_notional,
        Some(Decimal::from_str_exact("8").unwrap())
    );

    // Sibling-task protective re-entry lock blocks BUY!
    coord
        .locks
        .lock(follower, "sibling-task-id", leader, "mkt-1");
    let locked_res = coord
        .process(
            &task,
            &st,
            &adm_ctx,
            Some(&sreq),
            Some(Decimal::new(58, 2)),
            Some(Decimal::new(1, 2)),
            None,
        )
        .unwrap();
    assert!(!locked_res.allowed);
    assert_eq!(locked_res.stage, DecisionStage::ReentryLock);
    assert_eq!(locked_res.reason_code, "market_reentry_locked");

    // Generic reason codes ("skipped") rejected by DecisionEvidenceFactory!
    assert!(
        DecisionEvidenceFactory
            .build(
                &task,
                DecisionStage::Admission,
                "BUY",
                false,
                "skipped",
                now,
                None,
                None,
                BTreeMap::new()
            )
            .is_err()
    );

    // Overnight Europe/Budapest schedule (`22:00-06:00` Monday owns Tuesday `04:30` local)!
    let sched = TaskSchedule::new(
        true,
        "Europe/Budapest",
        NaiveTime::from_hms_opt(22, 0, 0).unwrap(),
        NaiveTime::from_hms_opt(6, 0, 0).unwrap(),
        Some(vec![1]), // Monday only
    )
    .unwrap();
    // 2026-12-08 03:30 UTC is Tuesday 04:30 CET, owned by Monday 2026-12-07 (`weekday == 1`)!
    let tue_early_utc = Utc.with_ymd_and_hms(2026, 12, 8, 3, 30, 0).unwrap();
    assert!(sched.admits_entry(tue_early_utc).unwrap());

    let mut live_lightning = task.clone();
    live_lightning.trade.detection_mode = TaskDetectionMode::Lightning;
    live_lightning.trade.run_mode = TaskRunMode::Live;
    live_lightning.version = 7;
    assert_eq!(
        live_lightning.trade.detection_mode.as_wire_str(),
        "lighting"
    );
}

#[test]
fn protective_exits_lot_reducer_arbitrator_loss_authority_and_trading_permissions() {
    let now = Utc.with_ymd_and_hms(2026, 12, 7, 15, 0, 0).unwrap();
    let policy = ProtectiveRiskPolicy {
        enabled: true,
        stop_loss_percent: Some(Decimal::from(20)),
        stop_loss_price: None,
        take_profit_percent: Some(Decimal::from(50)),
        take_profit_price: None,
        trailing_stop_percent: Some(Decimal::from(10)),
        layered_stop_loss: vec![LayeredLevel {
            trigger_percent: Some(Decimal::from(10)),
            exit_fraction: Decimal::new(40, 2),
            trigger_price: None,
        }],
        layered_take_profit: Vec::new(),
        trailing_activation_gain_percent: Some(Decimal::from(15)),
        policy_schema_version: 2,
    };
    policy.validate().unwrap();

    let lot = FillRiskLot {
        lot_id: "fill:1".into(),
        task_id: "task-1".into(),
        market_id: "mkt-1".into(),
        outcome_id: "tok-1".into(),
        entry_price: Decimal::new(50, 2),
        original_shares: Decimal::from(100),
        remaining_shares: Decimal::from(100),
        opened_at: now,
        peak_price: Decimal::new(60, 2),
        triggered_levels: Vec::new(),
        pending_exits: vec![PendingLayerExit {
            level_id: "sl:0".into(),
            remaining_shares: Decimal::from(40),
        }],
        retired_exits: Vec::new(),
    };

    // Priority 10 (`layered_stop_loss` pending `sl:0`) beats full `stop_loss` (20) until retired/completed!
    let d1 = ProtectiveExitEngine
        .evaluate(&lot, &policy, Decimal::new(38, 2))
        .unwrap();
    assert!(d1.should_exit);
    assert_eq!(d1.reason, "layered_stop_loss");
    assert_eq!(d1.shares_to_exit, Decimal::from(40));

    // Apply a full-risk fill of 75 shares leaving 25 shares (< 40 target for `sl:0`):
    // `RiskLotExitReducer` retires `sl:0` with its unchanged 40-share completion threshold!
    let durable = DurableRiskLot {
        follower_account: "acct-1".into(),
        leader_wallet: "0x7777777777777777777777777777777777777777".into(),
        entry_fill_id: "1".into(),
        lot,
        policy: policy.clone(),
        status: RiskLotStatus::Open,
        version: 1,
    };
    let reduced = RiskLotExitReducer::apply(
        &durable,
        &ProtectiveLotExitFill {
            fill_id: "exit-fill-1".into(),
            lot_id: "fill:1".into(),
            shares: Decimal::from(75),
            price: Decimal::new(38, 2),
            occurred_at: now,
            level_id: None,
            level_target_shares: None,
            protective_reason: None,
        },
    )
    .unwrap();
    assert_eq!(reduced.lot.remaining_shares, Decimal::from(25));
    assert!(reduced.lot.pending_exits.is_empty());
    assert_eq!(reduced.lot.retired_exits.len(), 1);
    assert_eq!(reduced.lot.retired_exits[0].level_id, "sl:0");
    assert_eq!(
        reduced.lot.retired_exits[0].remaining_shares,
        Decimal::from(40)
    );

    let encoded_targets =
        RiskLotCodec::encode_pending(&reduced.lot.pending_exits, &reduced.lot.retired_exits);
    assert!(encoded_targets.contains("protective_exit_targets.v2"));

    // `FullRiskExitArbitrator` cancels 1 partial layer round-robin, never cancels leader `COPY_SELL`,
    // and allocates `protective-free:<sha256>` for remaining free shares!
    let arb = FullRiskExitArbitrator::new();
    let claims = vec![
        ActiveLotSellClaim {
            reservation_id: "res-leader-sell".into(),
            order_id: Some("ord-1".into()),
            shares: Decimal::from(10),
            partial_layer: false,
        },
        ActiveLotSellClaim {
            reservation_id: "res-partial-sl".into(),
            order_id: Some("ord-2".into()),
            shares: Decimal::from(5),
            partial_layer: true,
        },
    ];
    let arb_out = arb
        .arbitrate(&reduced.lot, &policy, Decimal::new(38, 2), &claims)
        .unwrap();
    assert_eq!(
        arb_out.cancel_partial_reservation_id.as_deref(),
        Some("res-partial-sl")
    );
    assert_eq!(arb_out.free_shares_to_exit, Decimal::from(10));
    assert!(
        arb_out
            .free_allocation_id
            .as_deref()
            .unwrap()
            .starts_with("protective-free:")
    );

    // Conservative liquidation mark + Cash-neutral drawdown latching (`NewBuyLossAuthority`)!
    let liq = LiquidationMarkPolicy::net_liquidation_value(
        Decimal::from(50),
        &[DepthLevel {
            price: Decimal::new(60, 2),
            size: Decimal::from(100),
        }],
        Decimal::new(2, 2),
        25,
    )
    .unwrap();
    assert!(liq > Decimal::from(29) && liq < Decimal::from(30));

    let loss_pol = AccountLossPolicy {
        daily_realized_net_loss_cap: Decimal::from(50),
        mark_drawdown_cap: Decimal::from(100),
        maximum_age_seconds: 30,
    };
    let s0 = AccountLossState::default();
    let (ok1, s1) = NewBuyLossAuthority::evaluate_and_transition(
        &loss_pol,
        &s0,
        Decimal::from(1000),
        Decimal::ZERO,
        Decimal::ZERO,
        5,
    );
    assert!(ok1);
    // The user deposits $500 while portfolio drops $120 (`equity = 1380`, `contributions = 500` -> `neutral = 880`, `drawdown = 120 >= 100`)!
    let (ok2, s2) = NewBuyLossAuthority::evaluate_and_transition(
        &loss_pol,
        &s1,
        Decimal::from(1380),
        Decimal::from(500),
        Decimal::ZERO,
        5,
    );
    assert!(!ok2, "deposit must NEVER mask mark drawdown");
    assert!(s2.latched);

    // The drawdown is still there, so only `rebase` may clear the stop.
    assert!(
        NewBuyLossAuthority::reset_loss_stop(
            &loss_pol,
            &s2,
            s2.revision,
            false,
            Decimal::from(1380),
            Decimal::from(500),
            Decimal::ZERO
        )
        .is_err()
    );
    let s3 = NewBuyLossAuthority::reset_loss_stop(
        &loss_pol,
        &s2,
        s2.revision,
        true,
        Decimal::from(1380),
        Decimal::from(500),
        Decimal::ZERO,
    )
    .unwrap();
    assert!(!s3.latched);
    assert_eq!(s3.epoch, s2.epoch + 1);

    // AccountRiskAdmission + CircuitBreaker + TradingPermissionService (`runtime.full_stop` vs standard pause)
    let adm = AccountRiskAdmission::default();
    let snap = AccountAdmissionSnapshot {
        observed_at: now,
        coverage_complete: true,
        cash_before_reservations: Some(Decimal::from(500)),
        cash_change_since_observation: Decimal::ZERO,
        active_reserved_cash: Decimal::from(100),
        market_exposure_usdc: Some(Decimal::from(280)),
        event_exposure_usdc: Some(Decimal::from(280)),
        category_exposure_usdc: Some(Decimal::from(280)),
        owned_shares: Some(Decimal::from(50)),
        active_sell_reserved_shares: Decimal::from(20),
        loss_authority_allows_buy: Some(true),
    };
    assert_eq!(
        adm.admit_buy(&snap, now, Decimal::from(25), Some(Decimal::ONE))
            .reason_code,
        "MARKET_EXPOSURE_LIMIT"
    );
    assert!(
        adm.admit_sell(&snap, now, Decimal::from(30), false, None)
            .allowed
    );

    let cb = CircuitBreaker::new(2, 60_000, 1);
    cb.record_failure(1_000);
    cb.record_failure(2_000);
    assert_eq!(cb.state(), CircuitState::Open);
    assert!(!cb.allow_request(10_000));
    assert!(cb.allow_request(65_000));
    assert_eq!(cb.state(), CircuitState::HalfOpen);
    cb.record_success();
    assert_eq!(cb.state(), CircuitState::Closed);

    let perms = TradingPermissionService::default();
    perms.apply_state(true, "operator.pause", 1).unwrap();
    assert!(!perms.allows_dispatch(SubmissionPurpose::Standard));
    assert!(perms.allows_dispatch(SubmissionPurpose::ProtectiveExit));
    perms.apply_state(true, "runtime.full_stop", 2).unwrap();
    assert!(!perms.allows_dispatch(SubmissionPurpose::ProtectiveExit));
}

#[test]
fn leader_profile_has_every_feature_and_no_drawdown_for_equal_close_times() {
    let base_ms = 1_765_000_000_000_i64;
    let trades: Vec<ProfileTradeRow> = (0..12)
        .map(|i| ProfileTradeRow {
            timestamp_ms: base_ms - (12 - i) * 3_000, // 3s apart -> grouped & fast!
            side: "BUY".into(),
            price: Decimal::new(52, 2),
            notional_usdc: Decimal::from(25),
            condition_id: format!("cond-{}", i % 4),
            is_maker: Some(false),
        })
        .collect();
    let closed = vec![
        ProfileClosedPositionRow {
            opened_at_ms: Some(base_ms - 900_000),
            closed_at_ms: base_ms - 300_000, // 10 min hold
            realized_pnl_usdc: Some(Decimal::from(15)),
            cost_basis_usdc: Some(Decimal::from(50)),
            exit_avg_price: Some(Decimal::new(65, 2)),
        },
        ProfileClosedPositionRow {
            opened_at_ms: Some(base_ms - 900_000),
            closed_at_ms: base_ms - 300_000, // Identical close timestamp -> max_drawdown_30d MUST be None!
            realized_pnl_usdc: Some(Decimal::from(-5)),
            cost_basis_usdc: Some(Decimal::from(50)),
            exit_avg_price: Some(Decimal::new(45, 2)),
        },
    ];

    let profile = StrategyProfiler.evaluate(
        "0x7777777777777777777777777777777777777777",
        base_ms,
        &trades,
        &closed,
    );
    assert_eq!(profile.archetype, StrategyArchetype::FastCryptoScalper);
    assert!(profile.copyable);
    assert_eq!(profile.features.len(), STRATEGY_FEATURE_KEYS.len());
    for key in STRATEGY_FEATURE_KEYS {
        assert!(profile.features.contains_key(key), "missing feature {key}");
    }
    assert_eq!(profile.features["max_drawdown_30d"], None);
}

#[test]
fn leader_profile_reads_maker_and_taker_buys_and_counts_only_known_exits() {
    let base_ms = 1_765_000_000_000_i64;
    let trades: Vec<ProfileTradeRow> = (0..10)
        .map(|i| ProfileTradeRow {
            timestamp_ms: base_ms - (10 - i) * 120_000,
            side: if i % 2 == 0 {
                "MAKER_BUY".into()
            } else {
                "TAKER_BUY".into()
            },
            price: Decimal::new(80, 2),
            notional_usdc: Decimal::from(20),
            condition_id: format!("c-{}", i % 3),
            is_maker: None,
        })
        .collect();
    let closed = vec![
        ProfileClosedPositionRow {
            opened_at_ms: Some(base_ms - 600_000),
            closed_at_ms: base_ms - 200_000,
            realized_pnl_usdc: Some(Decimal::from(5)),
            cost_basis_usdc: Some(Decimal::from(20)),
            exit_avg_price: Some(Decimal::new(98, 2)), // >= 0.95
        },
        ProfileClosedPositionRow {
            opened_at_ms: Some(base_ms - 500_000),
            closed_at_ms: base_ms - 100_000,
            realized_pnl_usdc: Some(Decimal::from(2)),
            cost_basis_usdc: Some(Decimal::from(20)),
            exit_avg_price: None, // Missing exit price -> excluded from exit_prices_count!
        },
    ];

    let prof = StrategyProfiler.evaluate(
        "0x7777777777777777777777777777777777777777",
        base_ms,
        &trades,
        &closed,
    );
    assert_eq!(prof.lookback_days, 30);
    assert!(!prof.notes.is_empty());
    assert_eq!(prof.features["avg_entry_price"], Some(Decimal::new(80, 2)));
    assert_eq!(
        prof.features["near_certainty_entry_ratio"],
        Some(Decimal::ONE)
    );
    assert_eq!(prof.features["maker_fill_ratio"], Some(Decimal::new(5, 1)));
    assert_eq!(prof.features["taker_fill_ratio"], Some(Decimal::new(5, 1)));
    // 1 near-max exit out of 1 known exit price = 1.0 (NOT 1/2 = 0.5)!
    assert_eq!(prof.features["near_max_exit_ratio"], Some(Decimal::ONE));
    assert_eq!(prof.archetype, StrategyArchetype::NearCertaintySweeper);
}
