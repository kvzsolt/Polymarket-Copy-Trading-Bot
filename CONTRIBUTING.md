# Contributing

Thank you for helping. Bug reports, fixes, tests and better documentation are all welcome.

By taking part you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Security problems and private data

**Do not open a public issue for a security problem.** Report it
[privately on GitHub](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/security/advisories/new).

Never post a private key, an API key, a database password or your `secrets.env`, not even in part.
Read through logs and configuration files before you share them. If a key was published, consider it
stolen: move your funds and replace the key.

## Report a bug

Search the [issues](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/issues) first.
If the bug is new, open one with:

- the version (Rust or Python) and the commit you run
- paper or live mode
- what you did, what you expected and what happened instead
- the relevant part of the log and of your configuration, without secrets

Questions and ideas belong in the
[discussions](https://github.com/kvzsolt/Polymarket-Copy-Trading-Bot-Rust-Python/discussions).

## Before you write code

Small fixes can go straight into a pull request. For a new feature or a larger change, please open an
issue first, so that nobody spends time on something that does not fit.

The two versions are independent of each other. A change to one does not have to be repeated in the
other, but do mention it if both have the same bug.

## Set up

Fork the repository and create a branch from `main`. You need PostgreSQL 16 for the Rust tests, and
Docker for some of the Python ones.

### Rust

The right toolchain is installed on the first call, see `rust/rust-toolchain.toml`.

```bash
cd rust
export POSTGRES_BIN=/usr/lib/postgresql/16/bin    # the tests start their own server
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

### Python

Only Python 3.13 works.

```bash
cd python
python3.13 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && pip install --no-deps -e .
pip install ruff

ruff check .
python -m pytest -m "not integration and not release_gate" -q
python -m pytest -m release_gate -q

docker pull postgres:16-alpine                    # the tests do not download it themselves
python -m pytest -m integration -q
```

After a change to the dependencies in `pyproject.toml`, update the lock file and the requirements. The
checks compare them byte by byte, so use their version of `uv`:

```bash
pip install uv==0.11.31
uv lock
python scripts/generate_requirements.py
```

## Rules for the code

This software trades with real money, so a few things are not negotiable:

- **A bug fix comes with a test** that fails without the fix.
- **Tests never send a real order** and need no real key. Use the local test exchange or paper mode.
- **Money is decimal.** Prices, shares and amounts never pass through floating-point numbers.
- **When something is unknown, do not trade.** A missing price, balance or answer must never be
  replaced by a guess, and an order is never repeated before the exchange was asked about it.
- **No secrets in logs,** error messages, tests or example files.
- **Keep the documentation true.** A new or changed setting also belongs in the README and the example
  configuration of that version.

## Open a pull request

1. Keep it to one topic. Two small pull requests are easier to review than one large one.
2. Open it against `main`.
3. Describe what changes, why, and how you tested it. Say so if a change affects open positions,
   existing databases or configuration files.
4. Make sure that all checks pass, and answer the review comments.

`main` and `develop` only change through pull requests, and the maintainer merges them.

Your contribution is published under the [MIT License](LICENSE) of this project.
