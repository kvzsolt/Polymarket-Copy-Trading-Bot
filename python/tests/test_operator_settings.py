"""Settings and commands do what the documentation says."""

from __future__ import annotations

import argparse
from decimal import Decimal

import pytest

from pmcopy.bot_cli.commands.trading import register_trading_command
from pmcopy.config import loader
from pmcopy.services.accounts.copier_config import load_runtime_users_from_copiers
from pmcopy.services.trading.copy_strategy import get_trade_multiplier
from tests.multicopier.conftest import make_config

WALLET = "0x" + "11" * 20


@pytest.mark.parametrize(
    ("notional", "multiplier"), [("10", "0.8"), ("60", "0.8"), ("250", "0.5"), ("9000", "0.5")]
)
def test_the_documented_tier_format_works(notional: str, multiplier: str) -> None:
    tiers = "50:0.8,250:0.5"

    found = get_trade_multiplier(leader_notional_usdc=notional, tiered_multipliers=tiers)

    assert found == Decimal(multiplier)


def test_steps_and_ranges_can_be_mixed() -> None:
    tiers = "0-100:0.5,100:2,500+:3"

    found = [
        get_trade_multiplier(leader_notional_usdc=value, tiered_multipliers=tiers)
        for value in (50, 100, 499, 500)
    ]

    assert found == [Decimal("0.5"), Decimal(2), Decimal(2), Decimal(3)]


def test_pausing_needs_no_reason() -> None:
    parser = argparse.ArgumentParser()
    register_trading_command(parser.add_subparsers())

    assert parser.parse_args(["trading", "pause"]).reason == "paused by the operator"


def test_wallets_of_a_copiers_file_are_read_from_secrets_env(tmp_path, monkeypatch) -> None:
    """The README puts them there, and the loader refused the file because of it."""

    monkeypatch.setenv("PMCOPY_DEPLOYMENT_ROOT", str(tmp_path))
    monkeypatch.delenv("PRIMARY_FUNDER_ADDRESS", raising=False)
    (tmp_path / "secrets.env").write_text(
        f"PRIMARY_FUNDER_ADDRESS={WALLET}\nPRIMARY_PRIVATE_KEY=\n", encoding="utf-8"
    )
    (tmp_path / "secrets.env").chmod(0o600)
    copiers = tmp_path / "copiers.yml"
    copiers.write_text(
        "schema_version: 2\ncopiers:\n  - id: primary\n    enabled: true\n    mode: paper\n"
        "    wallet:\n      funder_address_env: PRIMARY_FUNDER_ADDRESS\n"
        "      private_key_env: PRIMARY_PRIVATE_KEY\n",
        encoding="utf-8",
    )

    assert loader._read_secret_overrides((tmp_path / "secrets.env").read_text()) == {}
    [user] = load_runtime_users_from_copiers(str(copiers), make_config())

    assert user.wallet.funder_address == WALLET
