# Polymarket Copy-Trading Bot

[![Rust checks](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/actions/workflows/rust.yml/badge.svg)](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/actions/workflows/rust.yml)
[![Python checks](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/actions/workflows/ci.yml/badge.svg)](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/actions/workflows/ci.yml)
![Rust 1.100](https://img.shields.io/badge/rust-1.100-b7410e.svg)
![Python 3.13](https://img.shields.io/badge/python-3.13-blue.svg)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

Copies the trades of the Polymarket wallets you choose. It runs on your own machine, with your own
key and your own PostgreSQL. No account and no cloud service.

The repository holds two versions of the same bot:

- **[Rust](rust/README.md)** is our main engine, rewritten from scratch for low latency. It is one
  program that talks to Polymarket directly, without an SDK.
- **[Python](python/README.md)** is the original. It is easier to change and has more tools, such as
  trader discovery and several follower accounts.

## How much faster is Rust?

**The Rust engine computes a copy 12 times faster than the Python engine it replaced.** Order math is
40 times faster, signing 16 times. The whole path on your machine, with database and network code, is
3 times faster.

### Engine against engine

Both ran on the same machine, each with a real PostgreSQL 16 that writes every change to disk:

| Step (median) | Python with CCXT | Rust | Improvement |
|---|---:|---:|---:|
| Read the leader's trade | 16.22 µs | **3.85 µs** | **4.2× faster** |
| Apply a price change, read the quote | 14.97 µs | **2.33 µs** | **6.4× faster** |
| Decide and size the copy | 75.25 µs | **20.05 µs** | **3.8× faster** |
| Round the price, compute amounts and fees | 123.33 µs | **3.07 µs** | **40.2× faster** |
| Sign the order (EIP-712 and ERC-7739) | 618.81 µs | **38.78 µs** | **16.0× faster** |
| Request body and login headers | 10.77 µs | **3.48 µs** | **3.1× faster** |
| **All computing together** | **859.33 µs** | **71.55 µs** | **12.0× faster** |
| Reserve the money in PostgreSQL | 1,122.47 µs | **1,022.84 µs** | **1.1× faster** |
| **Whole local path, up to a test exchange on the same machine** | **4,711 µs** | **1,518 µs** | **3.1× faster** |
| **Peak memory of the benchmark** | **595.8 MiB** | **13.4 MiB** | **44.5× less** |

### On the live market

The two versions in this repository, side by side in paper mode, following the same traders. The clock
starts when the trade reaches the bot and stops when the order is stored, right before it would leave:

| | Python | Rust |
|---|---:|---:|
| Was first | 10 times | **60 times** |
| Half of the copies were ready within | 0.94 s | **0.64 s** |
| Nine out of ten were ready within | 1.62 s | **1.39 s** |
| Memory | 176 MB | **25 MB** |
| Processor use, of one core | **1–2 %** | 4–7 % |

### What this means for you

- **Most of the time is spent waiting for Polymarket's servers,** mainly to look up a market the bot
  has not seen before. No language makes that faster. A server close to Polymarket and a fast Polygon
  endpoint of your own help more than anything else.
- **Follow a few traders, not dozens of very active ones.** With 14 of the busiest wallets, copies
  at times queued up for several seconds in both versions, and Rust lost its lead.
- **Polygon comes first.** The normal mode sees a trade once it is in a block. Both versions can also
  copy pending trades, see their READMEs.

<details>
<summary>How we measured</summary>

- **Engine against engine:** 300 to 3,000 repetitions per step on an Intel Core 7 240H with Debian, on
  6 and 7 December 2026. "Python with CCXT" is our earlier engine (Python 3.12, CCXT 4.5.87), which is
  larger than the version in `python/`. That version needs about 517 µs for its computing, and the Rust
  code in this repository about 60 µs. The whole local path was timed with a shorter decision step in
  Rust, which makes that row about 1 % too good.
- **Live market:** both versions unchanged on one laptop with a home internet connection, on
  26 December 2026. Four runs of eight minutes, each with eight other traders and $5 per copy. The
  table shows the 70 trades that both bots copied. A small local relay passed the trades on from a
  public Polygon node and noted the time. The end is the moment the order is written to the database.
  Signing and sending it come after that.
- **Not measured:** real orders with real money.

Measure the two versions in this repository yourself:

```bash
cd rust && cargo bench                                  # needs PostgreSQL 16, see rust/README.md
cd python && python scripts/bench_hotpath.py            # in the installed environment
```

</details>

## Which one should I use?

| | [Rust](rust/README.md) | [Python](python/README.md) |
|---|---|---|
| Best for | Running it | Changing and extending it |
| Exchange access | Direct, without an SDK | Through the CCXT library |
| Leader trades | Any Polygon WebSocket; pending trades with a Bravado key | Alchemy WebSocket, mined or pending |
| Follower accounts in one process | One | Several |
| Finds traders to copy | No, you name the wallets | Yes, with a Falcon API key |
| Paper mode | Yes | Yes |

## What both do

- See the trades of your leaders on chain and copy buys **and** sells.
- Size each copy by a fixed amount, a percentage, or in proportion to the leader's balance.
- Enforce limits per market, per trader and per day.
- Sell on their own with stop-loss and take-profit.
- Ask the exchange what happened before they ever repeat an order.

## Get started

Follow the README of the version you choose: [Rust](rust/README.md) or [Python](python/README.md).
Start in paper mode. It uses real leader trades and real order books, simulates the fills, and needs
no private key.

The two versions do not share configuration files, and each needs a PostgreSQL database of its own.
Do not run both on the same wallet: neither knows the open orders of the other.

## Risk

You can lose all the money you give this bot. Copied trades come later than the original and often
at a worse price, however fast the bot is. Check that Polymarket allows trading where you live. This
software comes without any warranty and is not financial advice. See [LICENSE](LICENSE).
