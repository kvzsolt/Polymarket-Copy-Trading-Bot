# Polymarket Copy-Trading Bot

Copies the trades of Polymarket wallets you choose, from your own machine, with your own key and
your own PostgreSQL. No account and no cloud service.

The repository holds two independent versions:

| | [`python/`](python/README.md) | [`rust/`](rust/README.md) |
|---|---|---|
| Best for | Changing and extending it | Running it: one binary, little memory |
| Exchange access | Through the CCXT library | Direct, without an SDK |
| Leader trades | Alchemy WebSocket, mined or pending | Any Polygon WebSocket; pending trades with a Bravado key |
| Follower accounts in one process | Several | One |
| Finds traders to copy | Yes, with a Falcon API key | No, you name the wallets |
| Paper mode | Yes | Yes |

Both copy buys and sells, size each trade, enforce limits per account and per trader, set
stop-losses, and ask the exchange what happened before they ever repeat an order.

They do not share configuration files, and each needs a PostgreSQL database of its own. Do not
run both on the same wallet: neither knows the open orders of the other.

Start with the README of the version you choose, and start in paper mode.

## Risk

You can lose all the money you give this bot. Copied trades come later than the original and often
at a worse price. Check that Polymarket allows trading where you live. This software comes without
any warranty and is not financial advice. See [LICENSE](LICENSE).
