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
