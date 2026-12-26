-- Complete schema of the copy-trading engine for an empty PostgreSQL 16 database.
--
-- Use a database of its own: the Python version of this bot has tables with the same names.

-- schema: public

-- function: copy_task_delete_guard()

CREATE FUNCTION copy_task_delete_guard() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.status = 'deleted' AND OLD.status <> 'deleted' THEN
        IF EXISTS (
            SELECT 1 FROM copy_task_risk_lots
             WHERE task_id = NEW.task_id AND status = 'open'
        ) THEN
            RAISE EXCEPTION 'copy task has open protective lots'
                USING ERRCODE = '23514';
        END IF;
        IF EXISTS (
            SELECT 1 FROM copy_task_budget_reservations
             WHERE task_id = NEW.task_id AND status = 'reserved'
        ) THEN
            RAISE EXCEPTION 'copy task has in-flight orders'
                USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

-- function: protective_fill_reason_immutable()

CREATE FUNCTION protective_fill_reason_immutable() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.protective_reason IS DISTINCT FROM OLD.protective_reason THEN
        RAISE EXCEPTION 'protective fill reason is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

-- function: trade_account_cash_movement_bind()

CREATE FUNCTION trade_account_cash_movement_bind() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM trade_accounts account
        WHERE account.canonical_account_id=NEW.canonical_account_id
            AND account.financial_scope=NEW.financial_scope
    ) THEN
        RAISE EXCEPTION 'cash_movement_account_conflict' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

-- function: trade_account_financial_advance()

CREATE FUNCTION trade_account_financial_advance() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    previous_scope text;
    current_scope text;
    affected_scope text;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        previous_scope := to_jsonb(OLD)->>TG_ARGV[0];
    END IF;
    IF TG_OP <> 'DELETE' THEN
        current_scope := to_jsonb(NEW)->>TG_ARGV[0];
    END IF;
    FOR affected_scope IN
        SELECT DISTINCT scope FROM unnest(ARRAY[previous_scope,current_scope]) AS scopes(scope)
        WHERE scope IS NOT NULL ORDER BY scope
    LOOP
        INSERT INTO trade_account_financial_state(canonical_account_id,revision)
        SELECT canonical_account_id,1 FROM trade_accounts WHERE financial_scope=affected_scope
        ON CONFLICT(canonical_account_id) DO UPDATE SET
            revision=trade_account_financial_state.revision+1,
            updated_at=clock_timestamp();
    END LOOP;
    RETURN NULL;
END;
$$;

-- function: trade_account_financial_initialize()

CREATE FUNCTION trade_account_financial_initialize() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO trade_account_financial_state(canonical_account_id)
    VALUES(NEW.canonical_account_id) ON CONFLICT DO NOTHING;
    RETURN NEW;
END;
$$;

-- function: trade_account_financial_monotone()

CREATE FUNCTION trade_account_financial_monotone() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'financial clock cannot be removed' USING ERRCODE='23514';
    END IF;
    IF NEW.canonical_account_id IS DISTINCT FROM OLD.canonical_account_id
        OR NEW.revision <= OLD.revision
    THEN
        RAISE EXCEPTION 'financial clock must advance without changing account'
            USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

-- function: trade_account_identity_immutable()

CREATE FUNCTION trade_account_identity_immutable() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF (NEW.canonical_account_id, NEW.venue_id, NEW.chain_id, NEW.funding_address, NEW.financial_scope)
        IS DISTINCT FROM
       (OLD.canonical_account_id, OLD.venue_id, OLD.chain_id, OLD.funding_address, OLD.financial_scope)
    THEN
        RAISE EXCEPTION 'canonical account identity and financial scope are immutable'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

-- function: trade_account_loss_reset_immutable()

CREATE FUNCTION trade_account_loss_reset_immutable() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'account_loss_reset_audit_immutable' USING ERRCODE='23514';
END;
$$;

-- function: trade_financial_evidence_immutable()

CREATE FUNCTION trade_financial_evidence_immutable() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'financial evidence is append-only' USING ERRCODE='23514';
END;
$$;

-- function: trade_owner_dispatch_resolution_guard()

CREATE FUNCTION trade_owner_dispatch_resolution_guard() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'trade_owner_dispatch_delete_denied' USING ERRCODE='23514';
    END IF;
    IF OLD.resolution='resolved' THEN
        -- Resolution evidence is terminal: no second outcome, retraction or
        -- identity rewrite is permitted after the append-only transition.
        IF NEW.admission_id IS DISTINCT FROM OLD.admission_id
            OR NEW.canonical_account_id IS DISTINCT FROM OLD.canonical_account_id
            OR NEW.owner_id IS DISTINCT FROM OLD.owner_id
            OR NEW.epoch IS DISTINCT FROM OLD.epoch
            OR NEW.dispatch_key IS DISTINCT FROM OLD.dispatch_key
            OR NEW.reservation_id IS DISTINCT FROM OLD.reservation_id
            OR NEW.intent_key IS DISTINCT FROM OLD.intent_key
            OR NEW.payload_sha256 IS DISTINCT FROM OLD.payload_sha256
            OR NEW.state IS DISTINCT FROM OLD.state
            OR NEW.resolution IS DISTINCT FROM OLD.resolution
            OR NEW.resolved_at IS DISTINCT FROM OLD.resolved_at
            OR NEW.resolved_order_id IS DISTINCT FROM OLD.resolved_order_id
            OR NEW.resolution_code IS DISTINCT FROM OLD.resolution_code
            OR NEW.created_at IS DISTINCT FROM OLD.created_at
        THEN
            RAISE EXCEPTION 'trade_owner_dispatch_resolution_immutable'
                USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.admission_id IS DISTINCT FROM OLD.admission_id
        OR NEW.canonical_account_id IS DISTINCT FROM OLD.canonical_account_id
        OR NEW.owner_id IS DISTINCT FROM OLD.owner_id
        OR NEW.epoch IS DISTINCT FROM OLD.epoch
        OR NEW.dispatch_key IS DISTINCT FROM OLD.dispatch_key
        OR NEW.reservation_id IS DISTINCT FROM OLD.reservation_id
        OR NEW.intent_key IS DISTINCT FROM OLD.intent_key
        OR NEW.payload_sha256 IS DISTINCT FROM OLD.payload_sha256
        OR NEW.created_at IS DISTINCT FROM OLD.created_at
    THEN
        RAISE EXCEPTION 'trade_owner_dispatch_identity_immutable'
            USING ERRCODE='23514';
    END IF;
    IF NEW.resolution='resolved'
        AND (NEW.resolved_at IS NULL OR NEW.resolution_code IS NULL)
    THEN
        RAISE EXCEPTION 'trade_owner_dispatch_resolution_evidence_required'
            USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

-- table: copy_task_budget_reservations

CREATE TABLE copy_task_budget_reservations (
    reservation_id text NOT NULL,
    follower_account text NOT NULL,
    task_id text NOT NULL,
    market_id text NOT NULL,
    sports_market_type text DEFAULT ''::text NOT NULL,
    amount numeric(38,18) NOT NULL,
    reserved_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    status text NOT NULL,
    fill_id text,
    committed_notional numeric(38,18),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    execution_state text DEFAULT 'pre_post'::text NOT NULL,
    settled_notional numeric(38,18) DEFAULT 0 NOT NULL,
    outcome_label text DEFAULT ''::text NOT NULL,
    settlement_kind text,
    CONSTRAINT copy_task_budget_reservations_amount_check CHECK ((amount > (0)::numeric)),
    CONSTRAINT copy_task_budget_reservations_check CHECK ((expires_at > reserved_at)),
    CONSTRAINT copy_task_budget_reservations_check1 CHECK ((((status = 'committed'::text) AND (fill_id IS NOT NULL) AND (committed_notional > (0)::numeric)) OR ((status <> 'committed'::text) AND (fill_id IS NULL) AND (committed_notional IS NULL)))),
    CONSTRAINT copy_task_budget_reservations_check2 CHECK (((settled_notional >= (0)::numeric) AND (settled_notional <= amount))),
    CONSTRAINT copy_task_budget_reservations_execution_state_check CHECK ((execution_state = ANY (ARRAY['pre_post'::text, 'retained'::text]))),
    CONSTRAINT copy_task_budget_reservations_follower_account_check CHECK ((btrim(follower_account) <> ''::text)),
    CONSTRAINT copy_task_budget_reservations_market_id_check CHECK ((btrim(market_id) <> ''::text)),
    CONSTRAINT copy_task_budget_reservations_outcome_label_check CHECK (((outcome_label = lower(btrim(outcome_label))) AND (length(outcome_label) <= 64) AND (outcome_label !~ '[[:cntrl:]]'::text))),
    CONSTRAINT copy_task_budget_reservations_reservation_id_check CHECK ((btrim(reservation_id) <> ''::text)),
    CONSTRAINT copy_task_budget_reservations_settlement_kind_check CHECK ((((status = 'committed'::text) AND (settlement_kind = ANY (ARRAY['fill'::text, 'release'::text]))) OR ((status <> 'committed'::text) AND (settlement_kind IS NULL)))),
    CONSTRAINT copy_task_budget_reservations_status_check CHECK ((status = ANY (ARRAY['reserved'::text, 'committed'::text, 'released'::text, 'expired'::text])))
);

-- table: copy_task_conditional_activations

CREATE TABLE copy_task_conditional_activations (
    activation_id text NOT NULL,
    task_id text NOT NULL,
    strategy_id text NOT NULL,
    activation_index integer NOT NULL,
    task_revision integer NOT NULL,
    policy_hash text NOT NULL,
    condition_true_since timestamp with time zone NOT NULL,
    evidence_hash text NOT NULL,
    evidence jsonb NOT NULL,
    state text NOT NULL,
    claimed_at timestamp with time zone NOT NULL,
    completed_at timestamp with time zone,
    decision_id text,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT copy_task_conditional_activations_activation_id_check CHECK ((activation_id ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT copy_task_conditional_activations_activation_index_check CHECK ((activation_index > 0)),
    CONSTRAINT copy_task_conditional_activations_check CHECK (((state = 'claimed'::text) = (completed_at IS NULL))),
    CONSTRAINT copy_task_conditional_activations_check1 CHECK (((completed_at IS NULL) OR (completed_at >= claimed_at))),
    CONSTRAINT copy_task_conditional_activations_detail_check CHECK ((jsonb_typeof(detail) = 'object'::text)),
    CONSTRAINT copy_task_conditional_activations_evidence_check CHECK ((jsonb_typeof(evidence) = 'object'::text)),
    CONSTRAINT copy_task_conditional_activations_evidence_hash_check CHECK ((evidence_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT copy_task_conditional_activations_policy_hash_check CHECK ((policy_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT copy_task_conditional_activations_state_check CHECK ((state = ANY (ARRAY['claimed'::text, 'fired'::text, 'rejected'::text, 'failed'::text]))),
    CONSTRAINT copy_task_conditional_activations_strategy_id_check CHECK ((btrim(strategy_id) <> ''::text)),
    CONSTRAINT copy_task_conditional_activations_task_revision_check CHECK ((task_revision > 0))
);

-- table: copy_task_conditional_triggers

CREATE TABLE copy_task_conditional_triggers (
    task_id text NOT NULL,
    strategy_id text NOT NULL,
    condition_true_since timestamp with time zone,
    activation_index integer DEFAULT 0 NOT NULL,
    last_activation_id text,
    last_activation_true_since timestamp with time zone,
    last_fired_at timestamp with time zone,
    cooldown_until timestamp with time zone,
    one_shot_consumed boolean DEFAULT false NOT NULL,
    last_evaluated_at timestamp with time zone,
    last_reason text DEFAULT 'never_evaluated'::text NOT NULL,
    last_evidence_hash text,
    version integer DEFAULT 1 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT copy_task_conditional_triggers_activation_index_check CHECK ((activation_index >= 0)),
    CONSTRAINT copy_task_conditional_triggers_check CHECK (((last_activation_id IS NULL) = (last_activation_true_since IS NULL))),
    CONSTRAINT copy_task_conditional_triggers_check1 CHECK (((last_activation_id IS NULL) = (last_fired_at IS NULL))),
    CONSTRAINT copy_task_conditional_triggers_last_activation_id_check CHECK (((last_activation_id IS NULL) OR (last_activation_id ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT copy_task_conditional_triggers_last_evidence_hash_check CHECK (((last_evidence_hash IS NULL) OR (last_evidence_hash ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT copy_task_conditional_triggers_last_reason_check CHECK ((last_reason ~ '^[a-z][a-z0-9_]{1,63}$'::text)),
    CONSTRAINT copy_task_conditional_triggers_strategy_id_check CHECK ((btrim(strategy_id) <> ''::text)),
    CONSTRAINT copy_task_conditional_triggers_version_check CHECK ((version > 0))
);

-- table: copy_task_decisions

CREATE TABLE copy_task_decisions (
    decision_id text NOT NULL,
    task_id text NOT NULL,
    task_revision bigint NOT NULL,
    policy_hash text NOT NULL,
    input_hash text NOT NULL,
    stage text NOT NULL,
    action text NOT NULL,
    allowed boolean NOT NULL,
    reason_code text NOT NULL,
    decided_at timestamp with time zone NOT NULL,
    market_id text,
    outcome_label text,
    policy_snapshot jsonb NOT NULL,
    input_identity jsonb NOT NULL,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT copy_task_decisions_action_check CHECK ((action = ANY (ARRAY['BUY'::text, 'SELL'::text, 'NONE'::text]))),
    CONSTRAINT copy_task_decisions_decision_id_check CHECK ((decision_id ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT copy_task_decisions_detail_check CHECK ((jsonb_typeof(detail) = 'object'::text)),
    CONSTRAINT copy_task_decisions_input_hash_check CHECK ((input_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT copy_task_decisions_input_identity_check CHECK ((jsonb_typeof(input_identity) = 'object'::text)),
    CONSTRAINT copy_task_decisions_policy_hash_check CHECK ((policy_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT copy_task_decisions_policy_snapshot_check CHECK ((jsonb_typeof(policy_snapshot) = 'object'::text)),
    CONSTRAINT copy_task_decisions_reason_code_check CHECK ((reason_code ~ '^[a-z][a-z0-9_]{1,63}$'::text)),
    CONSTRAINT copy_task_decisions_stage_check CHECK ((stage ~ '^[a-z][a-z0-9_]{1,63}$'::text)),
    CONSTRAINT copy_task_decisions_task_id_check CHECK ((btrim(task_id) <> ''::text)),
    CONSTRAINT copy_task_decisions_task_revision_check CHECK ((task_revision > 0))
);

-- table: copy_task_fill_ledger

CREATE TABLE copy_task_fill_ledger (
    fill_id text NOT NULL,
    reservation_id text NOT NULL,
    follower_account text NOT NULL,
    task_id text NOT NULL,
    market_id text NOT NULL,
    sports_market_type text DEFAULT ''::text NOT NULL,
    notional numeric(38,18) NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    outcome_label text DEFAULT ''::text NOT NULL,
    CONSTRAINT copy_task_fill_ledger_fill_id_check CHECK ((btrim(fill_id) <> ''::text)),
    CONSTRAINT copy_task_fill_ledger_follower_account_check CHECK ((btrim(follower_account) <> ''::text)),
    CONSTRAINT copy_task_fill_ledger_market_id_check CHECK ((btrim(market_id) <> ''::text)),
    CONSTRAINT copy_task_fill_ledger_notional_check CHECK ((notional > (0)::numeric)),
    CONSTRAINT copy_task_fill_ledger_outcome_label_check CHECK (((outcome_label = lower(btrim(outcome_label))) AND (length(outcome_label) <= 64) AND (outcome_label !~ '[[:cntrl:]]'::text)))
);

-- table: copy_task_protective_exit_fill_ledger

CREATE TABLE copy_task_protective_exit_fill_ledger (
    fill_id text NOT NULL,
    lot_id text NOT NULL,
    shares numeric(38,18) NOT NULL,
    price numeric(38,18) NOT NULL,
    level_id text,
    occurred_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    level_target_shares numeric,
    protective_reason text,
    CONSTRAINT copy_task_protective_exit_fill_ledger_fill_id_check CHECK ((btrim(fill_id) <> ''::text)),
    CONSTRAINT copy_task_protective_exit_fill_ledger_price_check CHECK (((price > (0)::numeric) AND (price <= (1)::numeric))),
    CONSTRAINT copy_task_protective_exit_fill_ledger_protective_reason_check CHECK ((protective_reason = ANY (ARRAY['stop_loss'::text, 'take_profit'::text, 'trailing_stop'::text, 'layered_stop_loss'::text, 'layered_take_profit'::text]))),
    CONSTRAINT copy_task_protective_exit_fill_ledger_shares_check CHECK ((shares > (0)::numeric))
);

-- table: copy_task_risk_lots

CREATE TABLE copy_task_risk_lots (
    lot_id text NOT NULL,
    entry_fill_id text NOT NULL,
    follower_account text NOT NULL,
    task_id text NOT NULL,
    leader_wallet text NOT NULL,
    market_id text NOT NULL,
    outcome_id text NOT NULL,
    entry_price numeric(38,18) NOT NULL,
    original_shares numeric(38,18) NOT NULL,
    remaining_shares numeric(38,18) NOT NULL,
    peak_price numeric(38,18) NOT NULL,
    policy_snapshot jsonb NOT NULL,
    triggered_levels jsonb DEFAULT '[]'::jsonb NOT NULL,
    status text NOT NULL,
    opened_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    closed_at timestamp with time zone,
    version integer DEFAULT 1 NOT NULL,
    pending_exits jsonb DEFAULT '[]'::jsonb NOT NULL,
    CONSTRAINT copy_task_risk_lots_check CHECK (((remaining_shares >= (0)::numeric) AND (remaining_shares <= original_shares))),
    CONSTRAINT copy_task_risk_lots_check1 CHECK ((((status = 'open'::text) AND (remaining_shares > (0)::numeric) AND (closed_at IS NULL)) OR ((status = 'closed'::text) AND (remaining_shares = (0)::numeric) AND (closed_at IS NOT NULL)))),
    CONSTRAINT copy_task_risk_lots_entry_fill_id_check CHECK ((btrim(entry_fill_id) <> ''::text)),
    CONSTRAINT copy_task_risk_lots_entry_price_check CHECK (((entry_price > (0)::numeric) AND (entry_price <= (1)::numeric))),
    CONSTRAINT copy_task_risk_lots_follower_account_check CHECK ((btrim(follower_account) <> ''::text)),
    CONSTRAINT copy_task_risk_lots_leader_wallet_check CHECK ((leader_wallet ~ '^0x[0-9a-f]{40}$'::text)),
    CONSTRAINT copy_task_risk_lots_lot_id_check CHECK ((btrim(lot_id) <> ''::text)),
    CONSTRAINT copy_task_risk_lots_market_id_check CHECK ((btrim(market_id) <> ''::text)),
    CONSTRAINT copy_task_risk_lots_original_shares_check CHECK ((original_shares > (0)::numeric)),
    CONSTRAINT copy_task_risk_lots_outcome_id_check CHECK ((btrim(outcome_id) <> ''::text)),
    CONSTRAINT copy_task_risk_lots_peak_price_check CHECK (((peak_price > (0)::numeric) AND (peak_price <= (1)::numeric))),
    CONSTRAINT copy_task_risk_lots_policy_snapshot_check CHECK ((jsonb_typeof(policy_snapshot) = 'object'::text)),
    CONSTRAINT copy_task_risk_lots_status_check CHECK ((status = ANY (ARRAY['open'::text, 'closed'::text]))),
    CONSTRAINT copy_task_risk_lots_triggered_levels_check CHECK ((jsonb_typeof(triggered_levels) = 'array'::text)),
    CONSTRAINT copy_task_risk_lots_version_check CHECK ((version > 0))
);

-- table: copy_tasks

CREATE TABLE copy_tasks (
    task_id text NOT NULL,
    name text NOT NULL,
    leader_wallet text NOT NULL,
    follower_account text NOT NULL,
    status text NOT NULL,
    monitoring_mode text NOT NULL,
    sizing_mode text NOT NULL,
    notifications_muted boolean DEFAULT false NOT NULL,
    version integer DEFAULT 1 NOT NULL,
    configuration jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT copy_tasks_configuration_check CHECK ((jsonb_typeof(configuration) = 'object'::text)),
    CONSTRAINT copy_tasks_follower_account_check CHECK ((btrim(follower_account) <> ''::text)),
    CONSTRAINT copy_tasks_leader_wallet_check CHECK ((leader_wallet ~ '^0x[0-9a-f]{40}$'::text)),
    CONSTRAINT copy_tasks_monitoring_mode_check CHECK ((monitoring_mode = ANY (ARRAY['normal'::text, 'priority'::text]))),
    CONSTRAINT copy_tasks_name_check CHECK ((btrim(name) <> ''::text)),
    CONSTRAINT copy_tasks_sizing_mode_check CHECK ((btrim(sizing_mode) <> ''::text)),
    CONSTRAINT copy_tasks_status_check CHECK ((status = ANY (ARRAY['active'::text, 'paused'::text, 'deleted'::text]))),
    CONSTRAINT copy_tasks_version_check CHECK ((version > 0))
);

-- table: fills

CREATE TABLE fills (
    id bigint NOT NULL,
    user_id text,
    leader_id text,
    order_id text,
    condition_id text,
    token_id text,
    side text,
    size_tokens text,
    price text,
    fee text,
    fill_ts bigint,
    fill_json jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    dedup_key text,
    fee_evidence_known boolean DEFAULT false NOT NULL,
    fee_currency text,
    CONSTRAINT fill_fee_currency_requires_amount CHECK (((fee_currency IS NULL) OR ((fee IS NOT NULL) AND fee_evidence_known))),
    CONSTRAINT fills_fee_currency_check CHECK ((((length(fee_currency) >= 1) AND (length(fee_currency) <= 256)) AND (fee_currency = btrim(fee_currency))))
);

-- sequence: fills_id_seq

CREATE SEQUENCE fills_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- sequence owned by: fills_id_seq

ALTER SEQUENCE fills_id_seq OWNED BY fills.id;

-- table: leader_sell_safety_scopes

CREATE TABLE leader_sell_safety_scopes (
    leader_wallet text NOT NULL,
    token_id text NOT NULL,
    reason text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

-- table: leader_signals

CREATE TABLE leader_signals (
    signal_id text NOT NULL,
    leader_wallet text NOT NULL,
    condition_id text NOT NULL,
    token_id text NOT NULL,
    side text NOT NULL,
    size numeric NOT NULL,
    price numeric NOT NULL,
    tx_hash text NOT NULL,
    log_index bigint DEFAULT 0 NOT NULL,
    block_number bigint,
    block_hash text DEFAULT ''::text NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    market_title text,
    outcome text,
    market_status text DEFAULT 'open'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT leader_signals_block_hash_check CHECK (((block_hash = ''::text) OR (block_hash ~ '^0x[0-9a-f]{64}$'::text))),
    CONSTRAINT leader_signals_block_number_check CHECK (((block_number IS NULL) OR (block_number >= 0))),
    CONSTRAINT leader_signals_condition_id_check CHECK ((((length(condition_id) >= 1) AND (length(condition_id) <= 256)) AND (btrim(condition_id) = condition_id))),
    CONSTRAINT leader_signals_leader_wallet_check CHECK ((leader_wallet ~ '^0x[0-9a-f]{40}$'::text)),
    CONSTRAINT leader_signals_log_index_check CHECK ((log_index >= 0)),
    CONSTRAINT leader_signals_market_status_check CHECK ((market_status = ANY (ARRAY['open'::text, 'closed'::text, 'resolved'::text, 'unknown'::text]))),
    CONSTRAINT leader_signals_market_title_check CHECK (((market_title IS NULL) OR (((length(market_title) >= 1) AND (length(market_title) <= 300)) AND (btrim(market_title) = market_title)))),
    CONSTRAINT leader_signals_outcome_check CHECK (((outcome IS NULL) OR (((length(outcome) >= 1) AND (length(outcome) <= 120)) AND (btrim(outcome) = outcome)))),
    CONSTRAINT leader_signals_price_check CHECK (((price > (0)::numeric) AND (price < (1)::numeric))),
    CONSTRAINT leader_signals_side_check CHECK ((side = ANY (ARRAY['BUY'::text, 'SELL'::text]))),
    CONSTRAINT leader_signals_signal_id_check CHECK ((((length(signal_id) >= 1) AND (length(signal_id) <= 128)) AND (btrim(signal_id) = signal_id))),
    CONSTRAINT leader_signals_size_check CHECK ((size > (0)::numeric)),
    CONSTRAINT leader_signals_token_id_check CHECK ((((length(token_id) >= 1) AND (length(token_id) <= 256)) AND (btrim(token_id) = token_id))),
    CONSTRAINT leader_signals_tx_hash_check CHECK ((tx_hash ~ '^0x[0-9a-f]{64}$'::text))
);

-- table: market_reentry_locks

CREATE TABLE market_reentry_locks (
    follower_account text NOT NULL,
    task_id text NOT NULL,
    leader_wallet text NOT NULL,
    market_id text NOT NULL,
    reason text NOT NULL,
    fill_id text NOT NULL,
    locked_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    revision bigint NOT NULL,
    CONSTRAINT market_reentry_locks_fill_id_check CHECK ((btrim(fill_id) <> ''::text)),
    CONSTRAINT market_reentry_locks_follower_account_check CHECK ((btrim(follower_account) <> ''::text)),
    CONSTRAINT market_reentry_locks_leader_wallet_check CHECK ((leader_wallet ~ '^0x[0-9a-f]{40}$'::text)),
    CONSTRAINT market_reentry_locks_market_id_check CHECK ((btrim(market_id) <> ''::text)),
    CONSTRAINT market_reentry_locks_reason_check CHECK ((reason = ANY (ARRAY['stop_loss'::text, 'take_profit'::text, 'trailing_stop'::text, 'layered_stop_loss'::text, 'layered_take_profit'::text]))),
    CONSTRAINT market_reentry_locks_revision_positive CHECK ((revision > 0))
);

-- sequence: market_reentry_lock_revision_seq

CREATE SEQUENCE market_reentry_lock_revision_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- sequence owned by: market_reentry_lock_revision_seq

ALTER SEQUENCE market_reentry_lock_revision_seq OWNED BY market_reentry_locks.revision;

-- table: order_reservations

CREATE TABLE order_reservations (
    id text NOT NULL,
    user_id text NOT NULL,
    order_intent_key text NOT NULL,
    condition_id text NOT NULL,
    token_id text NOT NULL,
    side text NOT NULL,
    reason text NOT NULL,
    reserved_usdc text DEFAULT '0'::text NOT NULL,
    reserved_size text DEFAULT '0'::text NOT NULL,
    status text NOT NULL,
    created_at bigint NOT NULL,
    updated_at bigint NOT NULL,
    expires_at bigint NOT NULL,
    order_id text,
    venue_order_id text,
    metadata_json jsonb
);

-- table: orders

CREATE TABLE orders (
    idempotency_key text NOT NULL,
    user_id text DEFAULT ''::text NOT NULL,
    leader_id text,
    order_id text,
    status text DEFAULT 'created'::text NOT NULL,
    request_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    response_json jsonb,
    attempt_count integer DEFAULT 1 NOT NULL,
    last_error text,
    matched_total text DEFAULT '0'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

-- table: positions

CREATE TABLE positions (
    user_id text NOT NULL,
    condition_id text NOT NULL,
    token_id text NOT NULL,
    leader_id text,
    size_tokens text NOT NULL,
    avg_entry_price text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    lifecycle text DEFAULT 'unknown'::text NOT NULL,
    settlement_price text,
    CONSTRAINT positions_check CHECK (((settlement_price IS NULL) OR ((lifecycle = 'settled'::text) AND ((settlement_price)::numeric >= (0)::numeric) AND ((settlement_price)::numeric <= (1)::numeric)))),
    CONSTRAINT positions_lifecycle_check CHECK ((lifecycle = ANY (ARRAY['unknown'::text, 'active'::text, 'settled'::text])))
);

-- table: signals

CREATE TABLE signals (
    signal_id text NOT NULL,
    payload_json jsonb NOT NULL,
    created_at double precision NOT NULL
);

-- table: trade_account_cash_movements

CREATE TABLE trade_account_cash_movements (
    movement_id bigint NOT NULL,
    canonical_account_id uuid NOT NULL,
    financial_scope text NOT NULL,
    movement_key text NOT NULL,
    movement_kind text NOT NULL,
    collateral_asset text NOT NULL,
    amount numeric NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    evidence_reference text NOT NULL,
    evidence_sha256 text NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT trade_account_cash_movements_amount_check CHECK (((amount > (0)::numeric) AND (amount <= '100000000000000000000000000000000000000'::numeric))),
    CONSTRAINT trade_account_cash_movements_collateral_asset_check CHECK (((length(collateral_asset) >= 1) AND (length(collateral_asset) <= 256))),
    CONSTRAINT trade_account_cash_movements_evidence_reference_check CHECK (((length(evidence_reference) >= 1) AND (length(evidence_reference) <= 256))),
    CONSTRAINT trade_account_cash_movements_evidence_sha256_check CHECK ((evidence_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT trade_account_cash_movements_financial_scope_check CHECK (((length(financial_scope) >= 1) AND (length(financial_scope) <= 256))),
    CONSTRAINT trade_account_cash_movements_movement_key_check CHECK (((length(movement_key) >= 1) AND (length(movement_key) <= 256))),
    CONSTRAINT trade_account_cash_movements_movement_kind_check CHECK ((movement_kind = ANY (ARRAY['deposit'::text, 'withdrawal'::text, 'transfer_in'::text, 'transfer_out'::text])))
);

-- sequence: trade_account_cash_movements_movement_id_seq

CREATE SEQUENCE trade_account_cash_movements_movement_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- sequence owned by: trade_account_cash_movements_movement_id_seq

ALTER SEQUENCE trade_account_cash_movements_movement_id_seq OWNED BY trade_account_cash_movements.movement_id;

-- table: trade_account_cash_observations

CREATE TABLE trade_account_cash_observations (
    observation_id uuid NOT NULL,
    canonical_account_id uuid NOT NULL,
    account_revision bigint NOT NULL,
    owner_id uuid NOT NULL,
    owner_epoch bigint NOT NULL,
    financial_revision bigint NOT NULL,
    covered_fill_id bigint NOT NULL,
    collateral_asset text NOT NULL,
    cash_amount numeric,
    coverage text NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    valid_until timestamp with time zone NOT NULL,
    evidence_reference text NOT NULL,
    evidence_sha256 text NOT NULL,
    payload_sha256 text NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT trade_account_cash_observations_account_revision_check CHECK ((account_revision > 0)),
    CONSTRAINT trade_account_cash_observations_cash_amount_check CHECK (((cash_amount >= (0)::numeric) AND (cash_amount <= '100000000000000000000000000000000000000'::numeric))),
    CONSTRAINT trade_account_cash_observations_check CHECK (((valid_until > observed_at) AND (valid_until <= (observed_at + '00:05:00'::interval)))),
    CONSTRAINT trade_account_cash_observations_check1 CHECK (((coverage <> 'complete'::text) OR (cash_amount IS NOT NULL))),
    CONSTRAINT trade_account_cash_observations_collateral_asset_check CHECK (((length(collateral_asset) >= 1) AND (length(collateral_asset) <= 256))),
    CONSTRAINT trade_account_cash_observations_coverage_check CHECK ((coverage = ANY (ARRAY['unknown'::text, 'incomplete'::text, 'complete'::text]))),
    CONSTRAINT trade_account_cash_observations_covered_fill_id_check CHECK ((covered_fill_id >= 0)),
    CONSTRAINT trade_account_cash_observations_evidence_reference_check CHECK (((length(evidence_reference) >= 1) AND (length(evidence_reference) <= 256))),
    CONSTRAINT trade_account_cash_observations_evidence_sha256_check CHECK ((evidence_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT trade_account_cash_observations_financial_revision_check CHECK ((financial_revision > 0)),
    CONSTRAINT trade_account_cash_observations_owner_epoch_check CHECK ((owner_epoch > 0)),
    CONSTRAINT trade_account_cash_observations_payload_sha256_check CHECK ((payload_sha256 ~ '^[0-9a-f]{64}$'::text))
);

-- table: trade_account_financial_state

CREATE TABLE trade_account_financial_state (
    canonical_account_id uuid NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT trade_account_financial_state_revision_check CHECK ((revision > 0))
);

-- table: trade_account_loss_days

CREATE TABLE trade_account_loss_days (
    canonical_account_id uuid NOT NULL,
    recognition_day date NOT NULL,
    realized_net numeric NOT NULL,
    financial_revision bigint NOT NULL,
    CONSTRAINT trade_account_loss_days_financial_revision_check CHECK ((financial_revision > 0))
);

-- table: trade_account_loss_resets

CREATE TABLE trade_account_loss_resets (
    canonical_account_id uuid NOT NULL,
    command_id uuid NOT NULL,
    payload_sha256 text NOT NULL,
    expected_revision bigint NOT NULL,
    resulting_revision bigint NOT NULL,
    reason text NOT NULL,
    rebase boolean NOT NULL,
    previous_epoch bigint NOT NULL,
    previous_high_water numeric,
    previous_reason text NOT NULL,
    resulting_epoch bigint NOT NULL,
    resulting_high_water numeric NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT trade_account_loss_resets_check CHECK ((resulting_revision = (expected_revision + 1))),
    CONSTRAINT trade_account_loss_resets_expected_revision_check CHECK ((expected_revision > 0)),
    CONSTRAINT trade_account_loss_resets_payload_sha256_check CHECK ((payload_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT trade_account_loss_resets_reason_check CHECK (((length(reason) >= 1) AND (length(reason) <= 256)))
);

-- table: trade_account_loss_state

CREATE TABLE trade_account_loss_state (
    canonical_account_id uuid NOT NULL,
    revision bigint NOT NULL,
    epoch bigint NOT NULL,
    high_water numeric,
    latched boolean NOT NULL,
    reason text NOT NULL,
    policy_sha256 text NOT NULL,
    daily_cap numeric NOT NULL,
    drawdown_cap numeric NOT NULL,
    financial_revision bigint NOT NULL,
    account_revision bigint NOT NULL,
    owner_epoch bigint NOT NULL,
    recognition_day date NOT NULL,
    daily_net numeric,
    equity numeric,
    contributions numeric,
    drawdown numeric,
    complete boolean NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    valid_until timestamp with time zone NOT NULL,
    builder_evidence jsonb,
    mark_evidence jsonb,
    cash_anchor numeric,
    CONSTRAINT trade_account_loss_state_account_revision_check CHECK ((account_revision > 0)),
    CONSTRAINT trade_account_loss_state_cash_anchor_check CHECK (((cash_anchor IS NULL) OR (cash_anchor <> ALL (ARRAY['NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric])))),
    CONSTRAINT trade_account_loss_state_check CHECK (((valid_until > observed_at) AND (valid_until <= (observed_at + '00:05:00'::interval)))),
    CONSTRAINT trade_account_loss_state_check1 CHECK (((NOT complete) OR ((high_water IS NOT NULL) AND (daily_net IS NOT NULL) AND (equity IS NOT NULL) AND (contributions IS NOT NULL) AND (drawdown IS NOT NULL) AND (cash_anchor IS NOT NULL) AND (builder_evidence IS NOT NULL) AND (mark_evidence IS NOT NULL)))),
    CONSTRAINT trade_account_loss_state_daily_cap_check CHECK (((daily_cap > (0)::numeric) AND (daily_cap <= '100000000000000000000000000000000000000'::numeric))),
    CONSTRAINT trade_account_loss_state_drawdown_cap_check CHECK (((drawdown_cap > (0)::numeric) AND (drawdown_cap <= '100000000000000000000000000000000000000'::numeric))),
    CONSTRAINT trade_account_loss_state_drawdown_check CHECK ((drawdown >= (0)::numeric)),
    CONSTRAINT trade_account_loss_state_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT trade_account_loss_state_financial_revision_check CHECK ((financial_revision > 0)),
    CONSTRAINT trade_account_loss_state_owner_epoch_check CHECK ((owner_epoch > 0)),
    CONSTRAINT trade_account_loss_state_policy_sha256_check CHECK ((policy_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT trade_account_loss_state_reason_check CHECK (((length(reason) >= 1) AND (length(reason) <= 128))),
    CONSTRAINT trade_account_loss_state_revision_check CHECK ((revision > 0))
);

-- table: trade_account_outcome_metadata

CREATE TABLE trade_account_outcome_metadata (
    canonical_account_id uuid NOT NULL,
    evidence_id text NOT NULL,
    evidence_sha256 text NOT NULL,
    payload_sha256 text NOT NULL,
    token_id text NOT NULL,
    market_id text NOT NULL,
    event_id text NOT NULL,
    category_id text NOT NULL,
    collateral_asset text NOT NULL,
    tick_size numeric NOT NULL,
    minimum_shares numeric NOT NULL,
    negative_risk boolean NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    valid_until timestamp with time zone NOT NULL,
    CONSTRAINT trade_account_outcome_metadata_category_id_check CHECK (((length(category_id) >= 1) AND (length(category_id) <= 256))),
    CONSTRAINT trade_account_outcome_metadata_check CHECK (((valid_until > observed_at) AND (valid_until <= (observed_at + '00:05:00'::interval)))),
    CONSTRAINT trade_account_outcome_metadata_collateral_asset_check CHECK (((length(collateral_asset) >= 1) AND (length(collateral_asset) <= 256))),
    CONSTRAINT trade_account_outcome_metadata_event_id_check CHECK (((length(event_id) >= 1) AND (length(event_id) <= 256))),
    CONSTRAINT trade_account_outcome_metadata_evidence_id_check CHECK (((length(evidence_id) >= 1) AND (length(evidence_id) <= 256))),
    CONSTRAINT trade_account_outcome_metadata_evidence_sha256_check CHECK ((evidence_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT trade_account_outcome_metadata_market_id_check CHECK (((length(market_id) >= 1) AND (length(market_id) <= 256))),
    CONSTRAINT trade_account_outcome_metadata_minimum_shares_check CHECK (((minimum_shares > (0)::numeric) AND (minimum_shares <= '100000000000000000000000000000000000000'::numeric))),
    CONSTRAINT trade_account_outcome_metadata_payload_sha256_check CHECK ((payload_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT trade_account_outcome_metadata_tick_size_check CHECK (((tick_size > (0)::numeric) AND (tick_size < (1)::numeric))),
    CONSTRAINT trade_account_outcome_metadata_token_id_check CHECK (((length(token_id) >= 1) AND (length(token_id) <= 256)))
);

-- table: trade_account_owners

CREATE TABLE trade_account_owners (
    canonical_account_id uuid NOT NULL,
    account_revision bigint NOT NULL,
    owner_id uuid NOT NULL,
    epoch bigint NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    phase text DEFAULT 'recovering'::text NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT trade_account_owners_account_revision_check CHECK ((account_revision > 0)),
    CONSTRAINT trade_account_owners_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT trade_account_owners_owner_id_check CHECK ((owner_id <> '00000000-0000-0000-0000-000000000000'::uuid)),
    CONSTRAINT trade_account_owners_phase_check CHECK ((phase = ANY (ARRAY['recovering'::text, 'active'::text, 'released'::text])))
);

-- table: trade_accounts

CREATE TABLE trade_accounts (
    canonical_account_id uuid NOT NULL,
    venue_id text NOT NULL,
    chain_id bigint NOT NULL,
    funding_address text NOT NULL,
    financial_scope text NOT NULL,
    state text DEFAULT 'quarantined'::text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    CONSTRAINT trade_accounts_chain_id_check CHECK ((chain_id > 0)),
    CONSTRAINT trade_accounts_financial_scope_check CHECK ((((length(financial_scope) >= 1) AND (length(financial_scope) <= 128)) AND (btrim(financial_scope) = financial_scope))),
    CONSTRAINT trade_accounts_funding_address_check CHECK ((funding_address ~ '^0x[0-9a-f]{40}$'::text)),
    CONSTRAINT trade_accounts_revision_check CHECK ((revision > 0)),
    CONSTRAINT trade_accounts_state_check CHECK ((state = ANY (ARRAY['quarantined'::text, 'ready'::text]))),
    CONSTRAINT trade_accounts_venue_id_check CHECK ((venue_id ~ '^[a-z][a-z0-9_]{0,31}$'::text))
);

-- table: trade_owner_dispatches

CREATE TABLE trade_owner_dispatches (
    admission_id uuid NOT NULL,
    canonical_account_id uuid NOT NULL,
    owner_id uuid NOT NULL,
    epoch bigint NOT NULL,
    dispatch_key text NOT NULL,
    reservation_id text NOT NULL,
    intent_key text NOT NULL,
    payload_sha256 text NOT NULL,
    state text DEFAULT 'admitted'::text NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    resolution text DEFAULT 'unresolved'::text NOT NULL,
    resolved_at timestamp with time zone,
    resolved_order_id text,
    resolution_code text,
    CONSTRAINT trade_owner_dispatch_resolution_check CHECK ((resolution = ANY (ARRAY['unresolved'::text, 'resolved'::text]))),
    CONSTRAINT trade_owner_dispatch_resolution_code_check CHECK (((resolution_code IS NULL) OR (resolution_code ~ '^[a-z][a-z0-9_]{0,79}$'::text))),
    CONSTRAINT trade_owner_dispatch_resolution_evidence_check CHECK ((((resolution = 'unresolved'::text) AND (state = ANY (ARRAY['admitted'::text, 'unknown'::text])) AND (resolved_at IS NULL) AND (resolved_order_id IS NULL) AND (resolution_code IS NULL)) OR ((resolution = 'resolved'::text) AND (state = 'resolved'::text) AND (resolved_at IS NOT NULL) AND (resolution_code IS NOT NULL)))),
    CONSTRAINT trade_owner_dispatch_resolved_order_check CHECK (((resolved_order_id IS NULL) OR ((length(resolved_order_id) >= 1) AND (length(resolved_order_id) <= 256)))),
    CONSTRAINT trade_owner_dispatches_dispatch_key_check CHECK (((length(dispatch_key) >= 1) AND (length(dispatch_key) <= 256))),
    CONSTRAINT trade_owner_dispatches_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT trade_owner_dispatches_intent_key_check CHECK (((length(intent_key) >= 1) AND (length(intent_key) <= 2048))),
    CONSTRAINT trade_owner_dispatches_payload_sha256_check CHECK ((payload_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT trade_owner_dispatches_state_check CHECK ((state = ANY (ARRAY['admitted'::text, 'unknown'::text, 'resolved'::text])))
);

-- table: trade_venue_fee_curves

CREATE TABLE trade_venue_fee_curves (
    canonical_account_id uuid NOT NULL,
    token_id text NOT NULL,
    revision bigint NOT NULL,
    market_id text NOT NULL,
    fee_asset text NOT NULL,
    fee_rate numeric NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    valid_until timestamp with time zone NOT NULL,
    CONSTRAINT trade_venue_fee_curves_check CHECK (((valid_until > observed_at) AND (valid_until <= (observed_at + '00:00:30'::interval)))),
    CONSTRAINT trade_venue_fee_curves_fee_rate_check CHECK (((fee_rate >= (0)::numeric) AND (fee_rate <= (1)::numeric))),
    CONSTRAINT trade_venue_fee_curves_revision_check CHECK ((revision > 0))
);

-- table: trading_account_control

CREATE TABLE trading_account_control (
    follower_account text NOT NULL,
    enabled boolean DEFAULT false NOT NULL,
    generation bigint DEFAULT 1 NOT NULL,
    reason text DEFAULT 'initially_paused'::text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_by text DEFAULT 'provisioner'::text NOT NULL,
    desired_running boolean DEFAULT false NOT NULL,
    lifecycle_managed boolean DEFAULT false NOT NULL,
    lifecycle_review_required boolean DEFAULT false NOT NULL,
    CONSTRAINT trading_account_control_follower_account_check CHECK (((btrim(follower_account) = follower_account) AND ((char_length(follower_account) >= 1) AND (char_length(follower_account) <= 128)))),
    CONSTRAINT trading_account_control_generation_check CHECK ((generation > 0))
);

-- table: trading_control

CREATE TABLE trading_control (
    singleton_id smallint NOT NULL,
    enabled boolean DEFAULT false NOT NULL,
    generation bigint DEFAULT 1 NOT NULL,
    reason text DEFAULT 'initially_paused'::text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_by text DEFAULT 'migration'::text NOT NULL,
    CONSTRAINT trading_control_singleton_id_check CHECK ((singleton_id = 1))
);

-- table: user_activities

CREATE TABLE user_activities (
    id bigint NOT NULL,
    wallet_address text NOT NULL,
    external_id text,
    transaction_hash text,
    data_json jsonb NOT NULL,
    created_at double precision NOT NULL,
    updated_at double precision NOT NULL
);

-- sequence: user_activities_id_seq

CREATE SEQUENCE user_activities_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- sequence owned by: user_activities_id_seq

ALTER SEQUENCE user_activities_id_seq OWNED BY user_activities.id;

-- table: user_positions

CREATE TABLE user_positions (
    wallet_address text NOT NULL,
    condition_id text NOT NULL,
    data_json jsonb NOT NULL,
    updated_at double precision NOT NULL
);

-- default: fills id

ALTER TABLE ONLY fills ALTER COLUMN id SET DEFAULT nextval('fills_id_seq'::regclass);

-- default: market_reentry_locks revision

ALTER TABLE ONLY market_reentry_locks ALTER COLUMN revision SET DEFAULT nextval('market_reentry_lock_revision_seq'::regclass);

-- default: trade_account_cash_movements movement_id

ALTER TABLE ONLY trade_account_cash_movements ALTER COLUMN movement_id SET DEFAULT nextval('trade_account_cash_movements_movement_id_seq'::regclass);

-- default: user_activities id

ALTER TABLE ONLY user_activities ALTER COLUMN id SET DEFAULT nextval('user_activities_id_seq'::regclass);

-- constraint: copy_task_budget_reservations copy_task_budget_reservations_pkey

ALTER TABLE ONLY copy_task_budget_reservations
    ADD CONSTRAINT copy_task_budget_reservations_pkey PRIMARY KEY (reservation_id);

-- constraint: copy_task_conditional_activations copy_task_conditional_activations_pkey

ALTER TABLE ONLY copy_task_conditional_activations
    ADD CONSTRAINT copy_task_conditional_activations_pkey PRIMARY KEY (activation_id);

-- constraint: copy_task_conditional_activations copy_task_conditional_activations_task_id_activation_index_key

ALTER TABLE ONLY copy_task_conditional_activations
    ADD CONSTRAINT copy_task_conditional_activations_task_id_activation_index_key UNIQUE (task_id, activation_index);

-- constraint: copy_task_conditional_triggers copy_task_conditional_triggers_pkey

ALTER TABLE ONLY copy_task_conditional_triggers
    ADD CONSTRAINT copy_task_conditional_triggers_pkey PRIMARY KEY (task_id);

-- constraint: copy_task_decisions copy_task_decisions_pkey

ALTER TABLE ONLY copy_task_decisions
    ADD CONSTRAINT copy_task_decisions_pkey PRIMARY KEY (decision_id);

-- constraint: copy_task_fill_ledger copy_task_fill_ledger_pkey

ALTER TABLE ONLY copy_task_fill_ledger
    ADD CONSTRAINT copy_task_fill_ledger_pkey PRIMARY KEY (fill_id);

-- constraint: copy_task_protective_exit_fill_ledger copy_task_protective_exit_fill_ledger_pkey

ALTER TABLE ONLY copy_task_protective_exit_fill_ledger
    ADD CONSTRAINT copy_task_protective_exit_fill_ledger_pkey PRIMARY KEY (fill_id);

-- constraint: copy_task_risk_lots copy_task_risk_lots_entry_fill_id_key

ALTER TABLE ONLY copy_task_risk_lots
    ADD CONSTRAINT copy_task_risk_lots_entry_fill_id_key UNIQUE (entry_fill_id);

-- constraint: copy_task_risk_lots copy_task_risk_lots_pkey

ALTER TABLE ONLY copy_task_risk_lots
    ADD CONSTRAINT copy_task_risk_lots_pkey PRIMARY KEY (lot_id);

-- constraint: copy_tasks copy_tasks_pkey

ALTER TABLE ONLY copy_tasks
    ADD CONSTRAINT copy_tasks_pkey PRIMARY KEY (task_id);

-- constraint: fills fills_pkey

ALTER TABLE ONLY fills
    ADD CONSTRAINT fills_pkey PRIMARY KEY (id);

-- constraint: leader_sell_safety_scopes leader_sell_safety_scopes_pkey

ALTER TABLE ONLY leader_sell_safety_scopes
    ADD CONSTRAINT leader_sell_safety_scopes_pkey PRIMARY KEY (leader_wallet, token_id);

-- constraint: leader_signals leader_signals_pkey

ALTER TABLE ONLY leader_signals
    ADD CONSTRAINT leader_signals_pkey PRIMARY KEY (signal_id);

-- constraint: market_reentry_locks market_reentry_locks_fill_id_key

ALTER TABLE ONLY market_reentry_locks
    ADD CONSTRAINT market_reentry_locks_fill_id_key UNIQUE (fill_id);

-- constraint: market_reentry_locks market_reentry_locks_pkey

ALTER TABLE ONLY market_reentry_locks
    ADD CONSTRAINT market_reentry_locks_pkey PRIMARY KEY (follower_account, task_id, leader_wallet, market_id);

-- constraint: order_reservations order_reservations_pkey

ALTER TABLE ONLY order_reservations
    ADD CONSTRAINT order_reservations_pkey PRIMARY KEY (id);

-- constraint: orders orders_pkey

ALTER TABLE ONLY orders
    ADD CONSTRAINT orders_pkey PRIMARY KEY (idempotency_key);

-- constraint: positions positions_pkey

ALTER TABLE ONLY positions
    ADD CONSTRAINT positions_pkey PRIMARY KEY (user_id, condition_id, token_id);

-- constraint: signals signals_pkey

ALTER TABLE ONLY signals
    ADD CONSTRAINT signals_pkey PRIMARY KEY (signal_id);

-- constraint: trade_account_cash_movements trade_account_cash_movements_canonical_account_id_movement__key

ALTER TABLE ONLY trade_account_cash_movements
    ADD CONSTRAINT trade_account_cash_movements_canonical_account_id_movement__key UNIQUE (canonical_account_id, movement_key);

-- constraint: trade_account_cash_movements trade_account_cash_movements_pkey

ALTER TABLE ONLY trade_account_cash_movements
    ADD CONSTRAINT trade_account_cash_movements_pkey PRIMARY KEY (movement_id);

-- constraint: trade_account_cash_observations trade_account_cash_observatio_canonical_account_id_financia_key

ALTER TABLE ONLY trade_account_cash_observations
    ADD CONSTRAINT trade_account_cash_observatio_canonical_account_id_financia_key UNIQUE (canonical_account_id, financial_revision);

-- constraint: trade_account_cash_observations trade_account_cash_observations_pkey

ALTER TABLE ONLY trade_account_cash_observations
    ADD CONSTRAINT trade_account_cash_observations_pkey PRIMARY KEY (observation_id);

-- constraint: trade_account_financial_state trade_account_financial_state_pkey

ALTER TABLE ONLY trade_account_financial_state
    ADD CONSTRAINT trade_account_financial_state_pkey PRIMARY KEY (canonical_account_id);

-- constraint: trade_account_loss_days trade_account_loss_days_pkey

ALTER TABLE ONLY trade_account_loss_days
    ADD CONSTRAINT trade_account_loss_days_pkey PRIMARY KEY (canonical_account_id, recognition_day);

-- constraint: trade_account_loss_resets trade_account_loss_resets_pkey

ALTER TABLE ONLY trade_account_loss_resets
    ADD CONSTRAINT trade_account_loss_resets_pkey PRIMARY KEY (canonical_account_id, command_id);

-- constraint: trade_account_loss_state trade_account_loss_state_pkey

ALTER TABLE ONLY trade_account_loss_state
    ADD CONSTRAINT trade_account_loss_state_pkey PRIMARY KEY (canonical_account_id);

-- constraint: trade_account_outcome_metadata trade_account_outcome_metadata_pkey

ALTER TABLE ONLY trade_account_outcome_metadata
    ADD CONSTRAINT trade_account_outcome_metadata_pkey PRIMARY KEY (canonical_account_id, evidence_id);

-- constraint: trade_account_owners trade_account_owners_pkey

ALTER TABLE ONLY trade_account_owners
    ADD CONSTRAINT trade_account_owners_pkey PRIMARY KEY (canonical_account_id);

-- constraint: trade_accounts trade_accounts_financial_scope_key

ALTER TABLE ONLY trade_accounts
    ADD CONSTRAINT trade_accounts_financial_scope_key UNIQUE (financial_scope);

-- constraint: trade_accounts trade_accounts_pkey

ALTER TABLE ONLY trade_accounts
    ADD CONSTRAINT trade_accounts_pkey PRIMARY KEY (canonical_account_id);

-- constraint: trade_accounts trade_accounts_venue_id_chain_id_funding_address_key

ALTER TABLE ONLY trade_accounts
    ADD CONSTRAINT trade_accounts_venue_id_chain_id_funding_address_key UNIQUE (venue_id, chain_id, funding_address);

-- constraint: trade_owner_dispatches trade_owner_dispatches_canonical_account_id_dispatch_key_key

ALTER TABLE ONLY trade_owner_dispatches
    ADD CONSTRAINT trade_owner_dispatches_canonical_account_id_dispatch_key_key UNIQUE (canonical_account_id, dispatch_key);

-- constraint: trade_owner_dispatches trade_owner_dispatches_pkey

ALTER TABLE ONLY trade_owner_dispatches
    ADD CONSTRAINT trade_owner_dispatches_pkey PRIMARY KEY (admission_id);

-- constraint: trade_owner_dispatches trade_owner_dispatches_reservation_id_key

ALTER TABLE ONLY trade_owner_dispatches
    ADD CONSTRAINT trade_owner_dispatches_reservation_id_key UNIQUE (reservation_id);

-- constraint: trade_venue_fee_curves trade_venue_fee_curves_pkey

ALTER TABLE ONLY trade_venue_fee_curves
    ADD CONSTRAINT trade_venue_fee_curves_pkey PRIMARY KEY (canonical_account_id, token_id, revision);

-- constraint: trading_account_control trading_account_control_pkey

ALTER TABLE ONLY trading_account_control
    ADD CONSTRAINT trading_account_control_pkey PRIMARY KEY (follower_account);

-- constraint: trading_control trading_control_pkey

ALTER TABLE ONLY trading_control
    ADD CONSTRAINT trading_control_pkey PRIMARY KEY (singleton_id);

-- constraint: user_activities user_activities_pkey

ALTER TABLE ONLY user_activities
    ADD CONSTRAINT user_activities_pkey PRIMARY KEY (id);

-- constraint: user_positions user_positions_pkey

ALTER TABLE ONLY user_positions
    ADD CONSTRAINT user_positions_pkey PRIMARY KEY (wallet_address, condition_id);

-- index: copy_task_protective_reservation_lot

CREATE INDEX copy_task_protective_reservation_lot ON order_reservations USING btree (((metadata_json ->> 'protective_lot_id'::text))) WHERE ((metadata_json ->> 'protective_lot_id'::text) IS NOT NULL);

-- index: idx_conditional_activations_state

CREATE INDEX idx_conditional_activations_state ON copy_task_conditional_activations USING btree (state, claimed_at DESC);

-- index: idx_conditional_activations_task_time

CREATE INDEX idx_conditional_activations_task_time ON copy_task_conditional_activations USING btree (task_id, claimed_at DESC);

-- index: idx_copy_task_decisions_input

CREATE INDEX idx_copy_task_decisions_input ON copy_task_decisions USING btree (input_hash);

-- index: idx_copy_task_decisions_policy

CREATE INDEX idx_copy_task_decisions_policy ON copy_task_decisions USING btree (policy_hash, decided_at DESC);

-- index: idx_copy_task_decisions_reason

CREATE INDEX idx_copy_task_decisions_reason ON copy_task_decisions USING btree (reason_code, decided_at DESC);

-- index: idx_copy_task_decisions_skips

CREATE INDEX idx_copy_task_decisions_skips ON copy_task_decisions USING btree (task_id, decided_at DESC) WHERE (allowed = false);

-- index: idx_copy_task_decisions_task_time

CREATE INDEX idx_copy_task_decisions_task_time ON copy_task_decisions USING btree (task_id, decided_at DESC);

-- index: idx_copy_task_exit_fills_lot_time

CREATE INDEX idx_copy_task_exit_fills_lot_time ON copy_task_protective_exit_fill_ledger USING btree (lot_id, occurred_at, fill_id);

-- index: idx_copy_task_fill_ledger_account_market

CREATE INDEX idx_copy_task_fill_ledger_account_market ON copy_task_fill_ledger USING btree (follower_account, market_id, occurred_at DESC);

-- index: idx_copy_task_fill_ledger_market_outcome

CREATE INDEX idx_copy_task_fill_ledger_market_outcome ON copy_task_fill_ledger USING btree (follower_account, market_id, outcome_label, occurred_at DESC);

-- index: idx_copy_task_fill_ledger_reservation

CREATE INDEX idx_copy_task_fill_ledger_reservation ON copy_task_fill_ledger USING btree (reservation_id, occurred_at, fill_id);

-- index: idx_copy_task_fill_ledger_sports_type

CREATE INDEX idx_copy_task_fill_ledger_sports_type ON copy_task_fill_ledger USING btree (task_id, sports_market_type, occurred_at DESC) WHERE (sports_market_type <> ''::text);

-- index: idx_copy_task_fill_ledger_task_time

CREATE INDEX idx_copy_task_fill_ledger_task_time ON copy_task_fill_ledger USING btree (task_id, occurred_at DESC);

-- index: idx_copy_task_risk_lots_market

CREATE INDEX idx_copy_task_risk_lots_market ON copy_task_risk_lots USING btree (market_id, outcome_id, status, opened_at);

-- index: idx_copy_task_risk_lots_open_follower

CREATE INDEX idx_copy_task_risk_lots_open_follower ON copy_task_risk_lots USING btree (follower_account, status, opened_at, lot_id);

-- index: idx_copy_tasks_follower_status

CREATE INDEX idx_copy_tasks_follower_status ON copy_tasks USING btree (follower_account, status, task_id);

-- index: idx_copy_tasks_leader_status

CREATE INDEX idx_copy_tasks_leader_status ON copy_tasks USING btree (leader_wallet, status, task_id);

-- index: idx_fills_account_watermark

CREATE INDEX idx_fills_account_watermark ON fills USING btree (user_id, id);

-- index: idx_fills_dedup

CREATE UNIQUE INDEX idx_fills_dedup ON fills USING btree (user_id, order_id, condition_id, side, fill_ts) WHERE (dedup_key IS NULL);

-- index: idx_fills_dedup_v2

CREATE UNIQUE INDEX idx_fills_dedup_v2 ON fills USING btree (user_id, order_id, condition_id, side, dedup_key) WHERE (dedup_key IS NOT NULL);

-- index: idx_fills_order

CREATE INDEX idx_fills_order ON fills USING btree (order_id);

-- index: idx_fills_user_condition

CREATE INDEX idx_fills_user_condition ON fills USING btree (user_id, condition_id);

-- index: idx_order_reservations_status

CREATE INDEX idx_order_reservations_status ON order_reservations USING btree (status);

-- index: idx_order_reservations_unique_active

CREATE UNIQUE INDEX idx_order_reservations_unique_active ON order_reservations USING btree (user_id, order_intent_key) WHERE (status = 'active'::text);

-- index: idx_order_reservations_user_token

CREATE INDEX idx_order_reservations_user_token ON order_reservations USING btree (user_id, token_id);

-- index: idx_orders_account_source_intent

CREATE INDEX idx_orders_account_source_intent ON orders USING btree (user_id, ((request_json ->> 'signal_id'::text)));

-- index: idx_orders_order_id

CREATE UNIQUE INDEX idx_orders_order_id ON orders USING btree (order_id) WHERE (order_id IS NOT NULL);

-- index: idx_orders_source_route_execution_intent

CREATE INDEX idx_orders_source_route_execution_intent ON orders USING btree (((request_json #>> '{recovery_metadata,source_route_execution,route,intent_key}'::text[]))) WHERE ((request_json #> '{recovery_metadata,source_route_execution}'::text[]) IS NOT NULL);

-- index: idx_positions_user_condition

CREATE INDEX idx_positions_user_condition ON positions USING btree (user_id, condition_id);

-- index: idx_reentry_locks_account_leader_market

CREATE INDEX idx_reentry_locks_account_leader_market ON market_reentry_locks USING btree (follower_account, leader_wallet, market_id);

-- index: idx_reentry_locks_leader

CREATE INDEX idx_reentry_locks_leader ON market_reentry_locks USING btree (leader_wallet, locked_at DESC);

-- index: idx_reentry_locks_market

CREATE INDEX idx_reentry_locks_market ON market_reentry_locks USING btree (market_id, locked_at DESC);

-- index: idx_task_budget_reservations_account_market

CREATE INDEX idx_task_budget_reservations_account_market ON copy_task_budget_reservations USING btree (follower_account, market_id, status, expires_at);

-- index: idx_task_budget_reservations_market_outcome

CREATE INDEX idx_task_budget_reservations_market_outcome ON copy_task_budget_reservations USING btree (follower_account, market_id, outcome_label, status, expires_at);

-- index: idx_task_budget_reservations_sports_type

CREATE INDEX idx_task_budget_reservations_sports_type ON copy_task_budget_reservations USING btree (task_id, sports_market_type, status, expires_at) WHERE (sports_market_type <> ''::text);

-- index: idx_task_budget_reservations_task_status

CREATE INDEX idx_task_budget_reservations_task_status ON copy_task_budget_reservations USING btree (task_id, status, expires_at);

-- index: leader_signals_fill_idx

CREATE UNIQUE INDEX leader_signals_fill_idx ON leader_signals USING btree (leader_wallet, tx_hash, token_id, side, log_index);

-- index: leader_signals_leader_idx

CREATE INDEX leader_signals_leader_idx ON leader_signals USING btree (leader_wallet, observed_at DESC);

-- index: leader_signals_observed_idx

CREATE INDEX leader_signals_observed_idx ON leader_signals USING btree (observed_at DESC);

-- index: source_identity_legacy_orders

CREATE INDEX source_identity_legacy_orders ON orders USING btree (leader_id, ((request_json #>> '{recovery_metadata,source_action_id}'::text[])));

-- index: trade_account_cash_movements_account

CREATE INDEX trade_account_cash_movements_account ON trade_account_cash_movements USING btree (canonical_account_id, occurred_at, movement_id);

-- index: trade_account_cash_observation_latest

CREATE INDEX trade_account_cash_observation_latest ON trade_account_cash_observations USING btree (canonical_account_id, financial_revision DESC);

-- index: trade_account_outcome_metadata_latest

CREATE INDEX trade_account_outcome_metadata_latest ON trade_account_outcome_metadata USING btree (canonical_account_id, token_id, observed_at DESC);

-- index: trade_owner_dispatches_recovery

CREATE INDEX trade_owner_dispatches_recovery ON trade_owner_dispatches USING btree (canonical_account_id, created_at, admission_id);

-- index: trade_owner_dispatches_unresolved

CREATE INDEX trade_owner_dispatches_unresolved ON trade_owner_dispatches USING btree (canonical_account_id, created_at, admission_id) WHERE (resolution = 'unresolved'::text);

-- trigger: copy_tasks copy_tasks_delete_guard

CREATE TRIGGER copy_tasks_delete_guard BEFORE UPDATE OF status ON copy_tasks FOR EACH ROW EXECUTE FUNCTION copy_task_delete_guard();

-- trigger: copy_task_protective_exit_fill_ledger protective_fill_reason_immutable

CREATE TRIGGER protective_fill_reason_immutable BEFORE UPDATE ON copy_task_protective_exit_fill_ledger FOR EACH ROW EXECUTE FUNCTION protective_fill_reason_immutable();

-- trigger: trade_account_cash_movements trade_account_cash_movement_bind_trigger

CREATE TRIGGER trade_account_cash_movement_bind_trigger BEFORE INSERT ON trade_account_cash_movements FOR EACH ROW EXECUTE FUNCTION trade_account_cash_movement_bind();

-- trigger: trade_account_cash_movements trade_account_cash_movement_immutable

CREATE TRIGGER trade_account_cash_movement_immutable BEFORE DELETE OR UPDATE ON trade_account_cash_movements FOR EACH ROW EXECUTE FUNCTION trade_financial_evidence_immutable();

-- trigger: trade_accounts trade_account_financial_initialize_trigger

CREATE TRIGGER trade_account_financial_initialize_trigger AFTER INSERT ON trade_accounts FOR EACH ROW EXECUTE FUNCTION trade_account_financial_initialize();

-- trigger: trade_account_financial_state trade_account_financial_monotone_trigger

CREATE TRIGGER trade_account_financial_monotone_trigger BEFORE DELETE OR UPDATE ON trade_account_financial_state FOR EACH ROW EXECUTE FUNCTION trade_account_financial_monotone();

-- trigger: trade_accounts trade_account_identity_immutable_trigger

CREATE TRIGGER trade_account_identity_immutable_trigger BEFORE UPDATE ON trade_accounts FOR EACH ROW EXECUTE FUNCTION trade_account_identity_immutable();

-- trigger: trade_account_loss_resets trade_account_loss_reset_immutable_trigger

CREATE TRIGGER trade_account_loss_reset_immutable_trigger BEFORE DELETE OR UPDATE ON trade_account_loss_resets FOR EACH ROW EXECUTE FUNCTION trade_account_loss_reset_immutable();

-- trigger: trade_account_outcome_metadata trade_account_outcome_metadata_immutable

CREATE TRIGGER trade_account_outcome_metadata_immutable BEFORE DELETE OR UPDATE ON trade_account_outcome_metadata FOR EACH ROW EXECUTE FUNCTION trade_financial_evidence_immutable();

-- trigger: trade_account_cash_observations trade_cash_observation_immutable

CREATE TRIGGER trade_cash_observation_immutable BEFORE DELETE OR UPDATE ON trade_account_cash_observations FOR EACH ROW EXECUTE FUNCTION trade_financial_evidence_immutable();

-- trigger: trade_account_cash_movements trade_financial_cash_movements

CREATE TRIGGER trade_financial_cash_movements AFTER INSERT ON trade_account_cash_movements FOR EACH ROW EXECUTE FUNCTION trade_account_financial_advance('financial_scope');

-- trigger: fills trade_financial_fills

CREATE TRIGGER trade_financial_fills AFTER INSERT OR DELETE OR UPDATE ON fills FOR EACH ROW EXECUTE FUNCTION trade_account_financial_advance('user_id');

-- trigger: copy_task_risk_lots trade_financial_lots

CREATE TRIGGER trade_financial_lots AFTER INSERT OR DELETE OR UPDATE ON copy_task_risk_lots FOR EACH ROW EXECUTE FUNCTION trade_account_financial_advance('follower_account');

-- trigger: orders trade_financial_orders

CREATE TRIGGER trade_financial_orders AFTER INSERT OR DELETE OR UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION trade_account_financial_advance('user_id');

-- trigger: positions trade_financial_positions

CREATE TRIGGER trade_financial_positions AFTER INSERT OR DELETE OR UPDATE ON positions FOR EACH ROW EXECUTE FUNCTION trade_account_financial_advance('user_id');

-- trigger: order_reservations trade_financial_reservations

CREATE TRIGGER trade_financial_reservations AFTER INSERT OR DELETE OR UPDATE ON order_reservations FOR EACH ROW EXECUTE FUNCTION trade_account_financial_advance('user_id');

-- trigger: trade_owner_dispatches trade_owner_dispatch_resolution_guard_trigger

CREATE TRIGGER trade_owner_dispatch_resolution_guard_trigger BEFORE DELETE OR UPDATE ON trade_owner_dispatches FOR EACH ROW EXECUTE FUNCTION trade_owner_dispatch_resolution_guard();

-- fk constraint: copy_task_budget_reservations copy_task_budget_reservations_task_id_fkey

ALTER TABLE ONLY copy_task_budget_reservations
    ADD CONSTRAINT copy_task_budget_reservations_task_id_fkey FOREIGN KEY (task_id) REFERENCES copy_tasks(task_id) ON DELETE RESTRICT;

-- fk constraint: copy_task_conditional_activations copy_task_conditional_activations_task_id_fkey

ALTER TABLE ONLY copy_task_conditional_activations
    ADD CONSTRAINT copy_task_conditional_activations_task_id_fkey FOREIGN KEY (task_id) REFERENCES copy_tasks(task_id) ON DELETE RESTRICT;

-- fk constraint: copy_task_conditional_triggers copy_task_conditional_triggers_task_id_fkey

ALTER TABLE ONLY copy_task_conditional_triggers
    ADD CONSTRAINT copy_task_conditional_triggers_task_id_fkey FOREIGN KEY (task_id) REFERENCES copy_tasks(task_id) ON DELETE RESTRICT;

-- fk constraint: copy_task_fill_ledger copy_task_fill_ledger_reservation_id_fkey

ALTER TABLE ONLY copy_task_fill_ledger
    ADD CONSTRAINT copy_task_fill_ledger_reservation_id_fkey FOREIGN KEY (reservation_id) REFERENCES copy_task_budget_reservations(reservation_id) ON DELETE RESTRICT;

-- fk constraint: copy_task_fill_ledger copy_task_fill_ledger_task_id_fkey

ALTER TABLE ONLY copy_task_fill_ledger
    ADD CONSTRAINT copy_task_fill_ledger_task_id_fkey FOREIGN KEY (task_id) REFERENCES copy_tasks(task_id) ON DELETE RESTRICT;

-- fk constraint: copy_task_protective_exit_fill_ledger copy_task_protective_exit_fill_ledger_lot_id_fkey

ALTER TABLE ONLY copy_task_protective_exit_fill_ledger
    ADD CONSTRAINT copy_task_protective_exit_fill_ledger_lot_id_fkey FOREIGN KEY (lot_id) REFERENCES copy_task_risk_lots(lot_id) ON DELETE RESTRICT;

-- fk constraint: copy_task_risk_lots copy_task_risk_lots_task_id_fkey

ALTER TABLE ONLY copy_task_risk_lots
    ADD CONSTRAINT copy_task_risk_lots_task_id_fkey FOREIGN KEY (task_id) REFERENCES copy_tasks(task_id) ON DELETE RESTRICT;

-- fk constraint: market_reentry_locks market_reentry_locks_task_id_fkey

ALTER TABLE ONLY market_reentry_locks
    ADD CONSTRAINT market_reentry_locks_task_id_fkey FOREIGN KEY (task_id) REFERENCES copy_tasks(task_id) ON DELETE RESTRICT;

-- fk constraint: trade_account_cash_movements trade_account_cash_movements_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_cash_movements
    ADD CONSTRAINT trade_account_cash_movements_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_account_cash_observations trade_account_cash_observations_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_cash_observations
    ADD CONSTRAINT trade_account_cash_observations_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_account_financial_state trade_account_financial_state_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_financial_state
    ADD CONSTRAINT trade_account_financial_state_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_account_loss_days trade_account_loss_days_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_loss_days
    ADD CONSTRAINT trade_account_loss_days_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_account_loss_resets trade_account_loss_resets_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_loss_resets
    ADD CONSTRAINT trade_account_loss_resets_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_account_loss_state trade_account_loss_state_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_loss_state
    ADD CONSTRAINT trade_account_loss_state_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_account_outcome_metadata trade_account_outcome_metadata_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_outcome_metadata
    ADD CONSTRAINT trade_account_outcome_metadata_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_account_owners trade_account_owners_canonical_account_id_fkey

ALTER TABLE ONLY trade_account_owners
    ADD CONSTRAINT trade_account_owners_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_owner_dispatches trade_owner_dispatches_canonical_account_id_fkey

ALTER TABLE ONLY trade_owner_dispatches
    ADD CONSTRAINT trade_owner_dispatches_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- fk constraint: trade_owner_dispatches trade_owner_dispatches_reservation_id_fkey

ALTER TABLE ONLY trade_owner_dispatches
    ADD CONSTRAINT trade_owner_dispatches_reservation_id_fkey FOREIGN KEY (reservation_id) REFERENCES order_reservations(id);

-- fk constraint: trade_venue_fee_curves trade_venue_fee_curves_canonical_account_id_fkey

ALTER TABLE ONLY trade_venue_fee_curves
    ADD CONSTRAINT trade_venue_fee_curves_canonical_account_id_fkey FOREIGN KEY (canonical_account_id) REFERENCES trade_accounts(canonical_account_id);

-- Whether this database holds simulated or real trades. The first start decides, and the bot
-- refuses the other mode afterwards.
CREATE TABLE engine_mode (
    singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    trading_mode text NOT NULL CHECK (trading_mode IN ('paper', 'live'))
);

-- New databases start with trading switched off. `pmcopy trading resume` switches it on.
INSERT INTO trading_control (singleton_id, enabled, generation, reason, updated_by)
VALUES (1, FALSE, 1, 'initially_paused', 'migration');
