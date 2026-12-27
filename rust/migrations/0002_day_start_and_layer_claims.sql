-- What each account was worth when its UTC day began. The daily drawdown limit is measured from it.
CREATE TABLE account_day_start_equity (
    user_id text NOT NULL,
    day date NOT NULL,
    equity numeric NOT NULL,
    net_contributions numeric NOT NULL,
    PRIMARY KEY (user_id, day)
);

-- Shares that a layered exit still has to sell after a partial fill, by layer.
ALTER TABLE copy_task_risk_lots
    ADD COLUMN layer_claims jsonb DEFAULT '{}'::jsonb NOT NULL;

-- How much less the cash of a reading may be, because orders were open when it was taken.
ALTER TABLE trade_account_cash_observations
    ADD COLUMN uncertain_usdc numeric DEFAULT 0 NOT NULL;
