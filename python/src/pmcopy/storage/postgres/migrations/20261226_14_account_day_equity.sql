-- First equity of each account on each UTC day. The daily loss limit compares with it, and it has
-- to survive a restart: otherwise a new process would start a new day after every loss.
CREATE TABLE IF NOT EXISTS account_day_equity (
    user_id     text NOT NULL,
    day         date NOT NULL,
    equity      numeric NOT NULL CHECK (equity >= 0),
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, day)
)
