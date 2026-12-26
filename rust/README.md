# pmcopy (Rust)

A self-hosted bot that copies the trades of Polymarket wallets you choose. One program, your own
PostgreSQL, your own key. It talks to Polymarket directly, without an SDK.

It starts in **paper** mode: real leader trades and real order books, simulated fills, no key.

The [Python version](../python/README.md) does the same job with more built-in tools, such as
trader discovery. The two do not share configuration files or a database.

## What it does

- **Sees leader trades on chain.** It reads `OrderFilled` events from any Polygon WebSocket and
  reads missed blocks again after a lost connection. With a Bravado key, a task can also copy
  trades that are still pending.
- **Copies buys and sells.** When a leader sells 30 % of a position, you sell 30 % of yours.
- **Sizes each trade** by a fixed amount, a percentage, or in proportion to the leader's balance.
- **Limits the risk** per order, market, event, category, leader and day, and keeps a reserve.
- **Exits on its own** with stop-loss, take-profit and trailing stop per trader.
- **Never sends an order twice.** The intent is stored before the order leaves. When an answer is
  lost, the bot asks the exchange what happened instead of trying again.

## Start in paper mode

You need Rust 1.100, PostgreSQL 16 and a Polygon WebSocket address (`wss://`), for example from
Alchemy, Infura or QuickNode.

```bash
cd rust
cargo build --release
cp target/release/pmcopy .          # the bot reads ./config, ./migrations and ./secrets.env

createuser --pwprompt pmcopy        # or: POSTGRES_PASSWORD=... docker compose up -d postgres
createdb --owner pmcopy pmcopy

cp secrets.env.example secrets.env
chmod 600 secrets.env               # fill in the DSN, the WebSocket and your wallet address

cp config/traders/trader.yml.example config/traders/whale.yml   # set the wallet to copy

./pmcopy tasks sync                 # creates the tables and loads the trader files
./pmcopy trading resume --reason "first start"
./pmcopy doctor --paper             # names everything that is still missing
./pmcopy run
```

The log goes to stderr, results go to stdout as JSON. `RUST_LOG=debug` shows more.

## Go live

Live mode sends real orders with real money.

1. Create a **second, empty database** and put its address into `secrets.env`. The bot refuses to
   trade live on a database with paper trades, because it would take them for real holdings.
2. Set `PMCOPY_ENVIRONMENT=live`, `PMCOPY__WALLET__PRIVATE_KEY` and
   `PMCOPY__WALLET__FUNDER_ADDRESS`. The wallet must be a Polymarket deposit wallet that has
   traded before, so that its approvals exist.
3. Set the limits in `config/risk.yml` to your account. The defaults suit about 350 USDC.
4. Run `./pmcopy tasks sync`, `./pmcopy trading resume --confirm LIVE --reason "go live"`,
   `./pmcopy doctor --live`, then `./pmcopy run`.

## Stops

| What | Blocks | How to clear it |
|---|---|---|
| `pmcopy trading pause --reason ...` | new buys and copied sells | `pmcopy trading resume` |
| Daily drawdown (`max_daily_drawdown_pct`) | new buys | by itself, the next day |
| Loss stop (`daily_realized_net_loss_cap_usdc`, `mark_drawdown_cap_usdc`) | new buys | `pmcopy risk reset --reason ...` |
| `app.kill_switch: true` | everything, also stop-losses | set it to `false` and restart |

The bot cannot tell a withdrawal from a loss. After taking money out, run
`pmcopy risk reset --rebase --reason "withdrawal"` if the loss stop has tripped.

## Commands

| Command | Purpose |
|---|---|
| `run` | Copy trades until Ctrl-C |
| `tasks sync [--prune]`, `tasks list` | Load the trader files, show the tasks |
| `doctor --paper` or `--live` | Check that the bot can do its work |
| `status`, `positions`, `orders pending` | Show the state |
| `trading status`, `pause`, `resume` | The trading switch |
| `risk status`, `risk reset` | The loss stop |
| `drift check` | Compare the stored positions with Polymarket |
| `redeem [--execute]` | Show or redeem won positions (needs a relayer key) |
| `profile-leader --wallet 0x...` | Analyse how a wallet trades |
| `reconcile`, `reservations`, `stale-locks` | Repair after a crash |
| `config explain [name]` | Explain one setting, or list all |

## Configuration

Later layers win: built-in defaults, `config/*.yml`, `config/environments/<environment>/*.yml`,
`secrets.env`, then environment variables. `risk.max_open_positions` becomes
`PMCOPY__RISK__MAX_OPEN_POSITIONS`.

A setting that does not exist stops the start, so a typing error cannot switch a limit off.
Secrets are refused in YAML files.

## Tests

```bash
export POSTGRES_BIN=/usr/lib/postgresql/16/bin    # the tests start their own PostgreSQL
cargo test
cargo clippy --all-targets -- -D warnings
cargo bench
```

`tests/runtime_end_to_end.rs` runs the whole bot against a local copy of the exchange, from a
trader file to signed live orders.

## Risk

You can lose all the money you give this bot. Copying a good trader is not a safe strategy: you
buy later and often at a worse price. Check that Polymarket allows trading where you live. The
software comes without any warranty, see [LICENSE](../LICENSE).
