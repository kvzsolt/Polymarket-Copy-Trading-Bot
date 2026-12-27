# pmcopy (Rust)

A self-hosted bot that copies the trades of Polymarket wallets you choose. One program, your own
PostgreSQL, your own key. It talks to Polymarket directly, without an SDK.

It starts in **paper** mode: real leader trades and real order books, simulated fills, no key.

The [Python version](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/tree/main/python) does the same job with more built-in tools, such as
trader discovery. The two do not share configuration files or a database.

## What it does

- **Sees leader trades on chain.** It reads `OrderFilled` events from any Polygon WebSocket and
  reads missed blocks again after a lost connection. With a Bravado key, a task can also copy
  trades that are still pending.
- **Copies buys and sells.** When a leader sells 30 % of a position, you sell 30 % of what the bot
  bought. Shares you bought yourself are never touched.
- **Refuses bad copies:** a buy that is older than two minutes, or whose price has moved further
  from the leader's than the trader file allows.
- **Sizes each trade** by a fixed amount, a percentage, or in proportion to the leader's balance.
- **Limits the risk** per order, market, event, category, leader and day, and keeps a reserve.
- **Exits on its own** with stop-loss, take-profit and trailing stop per trader.
- **Never sends an order twice.** The intent is stored before the order leaves. When an answer is
  lost, the bot asks the exchange what happened instead of trying again.

## Start in paper mode

You need PostgreSQL 16. Trades are read from a free public Polygon node until you set your own.

For Linux on x86-64 with glibc 2.34 or newer, download the program from the
[releases](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/releases) and unpack it:

```bash
tar xzf pmcopy-2.0.0-linux-x86_64.tar.gz
cd pmcopy-2.0.0-linux-x86_64
```

On any other system, build it yourself with Rust 1.100:

```bash
cd rust
cargo build --release
cp target/release/pmcopy .
```

Create the database in your PostgreSQL:

```bash
createuser --pwprompt pmcopy
createdb --owner pmcopy pmcopy
```

Or start one with Docker, with a password of your own:

```bash
docker run -d --name pmcopy-postgres --restart unless-stopped \
  -e POSTGRES_USER=pmcopy -e POSTGRES_PASSWORD=change-me \
  -p 127.0.0.1:5432:5432 -v pmcopy_postgres:/var/lib/postgresql/data postgres:16-alpine
```

The bot reads `./config`, `./migrations` and `./secrets.env`, so stay in its folder:

```bash
cp secrets.env.example secrets.env
chmod 600 secrets.env               # fill in the DSN and your wallet address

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
3. Set a Polygon endpoint of your own in `secrets.env`. A free public one can be slow or refuse
   requests when you need it.
4. Set the limits in `config/risk.yml` to your account. The defaults suit about 350 USDC.
5. Run `./pmcopy tasks sync`, `./pmcopy trading resume --confirm LIVE --reason "go live"`,
   `./pmcopy doctor --live`, then `./pmcopy run`.

## Good to know

- **Won positions** count with their full value, but the money is free only after you redeem them,
  on the website or with `pmcopy redeem --execute`.
- **After more than three hours offline** the bot skips what it missed and says so in the log
  (`trades_missed`). Check then whether the traders still hold your open positions.
- **Orders have a minimum of 5 shares.** A smaller part of an exit is rounded up to it, and a rest
  that could not be sold any more goes along.
- **After a crash** the next start first clears up every order without a result. That can take a
  few minutes.
- **Not supported:** trading against a trader, limit orders, and copying splits, merges and
  conversions. A trader file that asks for them is refused.

## Stops

| What | Blocks | How to clear it |
|---|---|---|
| `pmcopy trading pause --reason ...` | new buys and copied sells | `pmcopy trading resume` |
| Daily drawdown (`max_daily_drawdown_pct`) | new buys | by itself, the next day (UTC) |
| Loss stop (`daily_realized_net_loss_cap_usdc`, `mark_drawdown_cap_usdc`) | new buys | `pmcopy risk reset --reason ...` |
| `app.kill_switch: true` | everything, also stop-losses | set it to `false` and restart |

The daily drawdown is measured from the first buy of the day and includes the losses of open
positions. The bot cannot tell a withdrawal from a loss. If one of the two limits blocks buys after
you took money out, run `pmcopy risk reset --rebase --reason "withdrawal"`.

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
software comes without any warranty, see [LICENSE](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/blob/main/LICENSE).
