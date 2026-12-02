"""Canonical config/traders/<name>.yml loader contracts."""

from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path

import pytest
import yaml

from pmcopy.config.app_config import AppConfig, CopyTradingConfig, EnvValidationError, load_config
from pmcopy.config.trader_config import TraderConfig
from pmcopy.orchestrators.copy_tasks.v1_runtime_bootstrap import _seed_tasks_from_trader_configs

WALLET = "0x" + "a" * 40
WALLET_B = "0x" + "b" * 40


def _overrides() -> dict:
    return {
        "database": {"dsn": "postgresql://test:test@localhost/test"},
        "wallet": {"funder_address": "0x" + "1" * 40},
        "detection": {
            "onchain": {
                "alchemy_wss_url": "wss://polygon-mainnet.g.alchemy.com/v2/test-key-123"
            }
        },
    }


def _tree(tmp_path: Path, files: dict[str, dict]) -> Path:
    config_dir = tmp_path / "config"
    config_dir.mkdir(parents=True, exist_ok=True)
    for relative, payload in files.items():
        target = config_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(yaml.safe_dump(payload), encoding="utf-8")
    return config_dir


def test_trader_file_defines_wallet_override_and_task(tmp_path: Path) -> None:
    config_dir = _tree(
        tmp_path,
        {
            "copy_trading.yml": {"copy_decision_min_score": 0.3},
            "traders/steady.yml": {
                "wallet": WALLET,
                "enabled": True,
                "max_entry_price_drift_pct": 9.0,
                "task": {
                    "sizing_mode": "percentage",
                    "trigger": {"enabled": True, "min_notional": 1, "max_notional": 100},
                    "sizing": {"mode": "proportional", "percentage": 7},
                },
            },
        },
    )

    config = load_config(_overrides(), config_dir=config_dir)

    assert config.copy_trading.enabled_wallets() == (WALLET,)
    assert config.copy_trading.leader_override(WALLET) is not None
    assert config.entry_price_drift_pct_for_leader(WALLET) == 9.0
    trader = config.copy_trading.trader_for_wallet(WALLET)
    assert trader is not None
    assert trader.name == "steady"
    assert trader.task is not None
    assert trader.task.sizing_mode == "proportional"
    assert trader.task.trigger.max_notional == 100
    assert trader.task.sizing.percentage == 7


def test_trader_files_are_projected_into_legacy_wallets_shape(tmp_path: Path) -> None:
    config_dir = _tree(
        tmp_path,
        {
            "traders/alpha.yml": {"wallet": WALLET, "enabled": False},
            "traders/beta.yml": {"wallet": WALLET_B, "enabled": True},
        },
    )

    config = load_config(_overrides(), config_dir=config_dir)

    assert config.copy_trading.enabled_wallets() == (WALLET_B,)
    assert [(item.wallet, item.enabled) for item in config.copy_trading.wallets] == [
        (WALLET, False),
        (WALLET_B, True),
    ]


def test_duplicate_wallet_across_trader_files_fails_closed(tmp_path: Path) -> None:
    config_dir = _tree(
        tmp_path,
        {
            "traders/alpha.yml": {"wallet": WALLET},
            "traders/beta.yml": {"wallet": WALLET},
        },
    )

    with pytest.raises(EnvValidationError, match="defined in both"):
        load_config(_overrides(), config_dir=config_dir)


def test_trader_file_without_wallet_fails_closed(tmp_path: Path) -> None:
    config_dir = _tree(tmp_path, {"traders/alpha.yml": {"enabled": True}})

    with pytest.raises(EnvValidationError, match="valid wallet address"):
        load_config(_overrides(), config_dir=config_dir)


def test_trader_task_rejects_unknown_keys(tmp_path: Path) -> None:
    config_dir = _tree(
        tmp_path,
        {
            "traders/alpha.yml": {
                "wallet": WALLET,
                "task": {"surprise": True},
            },
        },
    )

    with pytest.raises(EnvValidationError, match="surprise"):
        load_config(_overrides(), config_dir=config_dir)


class _SeedRepository:
    """Minimal durable task repository for the file-task seeding test."""

    def __init__(self) -> None:
        self.tasks: dict[str, object] = {}

    async def get(self, task_id: str) -> object | None:
        return self.tasks.get(task_id)

    async def create(self, task: object) -> None:
        self.tasks[task.task_id] = task


def test_trader_task_is_seedable_into_a_copy_task() -> None:
    """The YAML task block converts into a valid durable CopyTask seed."""

    async def scenario() -> None:
        trader = TraderConfig.model_validate(
            {
                "name": "steady",
                "wallet": WALLET,
                "enabled": True,
                "task": {"sizing_mode": "percentage", "sizing": {"percentage": 7}},
            }
        )
        cfg = dataclasses.replace(
            AppConfig(),
            copy_trading=CopyTradingConfig.model_validate({"traders": [trader]}),
        )
        repo = _SeedRepository()
        created = await _seed_tasks_from_trader_configs(
            config=cfg,
            task_repository=repo,
            contexts=[],
        )

        assert created == 1
        task = repo.tasks["steady"]
        assert task.task_id == "steady"
        assert task.leader_wallet == WALLET
        assert task.sizing_mode == "proportional"
        assert task.sizing.percentage == 7

    asyncio.run(scenario())


@pytest.mark.asyncio
async def test_tasks_sync_prune_preserves_startup_copier_task_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import argparse
    from unittest.mock import AsyncMock

    from pmcopy.bot_cli.commands import tasks as tasks_command
    from pmcopy.services.accounts.multi_user_config import load_runtime_users
    from pmcopy.storage.postgres import connection, copy_task_repository

    config_dir = _tree(tmp_path, {"traders/steady.yml": {"wallet": WALLET, "task": {}}})
    roster = tmp_path / "copiers.yml"
    roster.write_text(
        yaml.safe_dump({
            "schema_version": 2,
            "copiers": [
                {
                    "id": account,
                    "enabled": True,
                    "mode": "paper",
                    "wallet": {"funder_address_env": f"{account.upper()}_FUNDER"},
                    "limits": {"max_order_quote": "5", "max_open_exposure_quote": "50"},
                    "follows": [{
                        "leader_address": WALLET,
                        "enabled": True,
                        "sizing": {"mode": "fixed", "quote_amount": "2"},
                    }],
                }
                for account in ("alice", "bob")
            ],
        }),
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ALICE_FUNDER", "0x" + "c" * 40)
    monkeypatch.setenv("BOB_FUNDER", "0x" + "d" * 40)
    config = load_config(
        {**_overrides(), "app": {"copiers_config_file": str(roster)}},
        config_dir=config_dir,
    )
    repo = _SeedRepository()

    async def save(task, *, expected_version):
        assert repo.tasks[task.task_id].version == expected_version
        repo.tasks[task.task_id] = task

    async def list_active():
        return list(repo.tasks.values())

    monkeypatch.setattr(tasks_command, "load_config", lambda: config)
    monkeypatch.setattr(connection, "init_pool", AsyncMock())
    monkeypatch.setattr(connection, "shutdown_pool", AsyncMock())
    monkeypatch.setattr(copy_task_repository, "PostgresCopyTaskRepository", lambda pool: repo)
    monkeypatch.setattr(repo, "save", save, raising=False)
    monkeypatch.setattr(repo, "list_active", list_active, raising=False)
    users = load_runtime_users([WALLET], config)
    await _seed_tasks_from_trader_configs(
        config=config, task_repository=repo, contexts=[user.follows[WALLET] for user in users]
    )

    assert await tasks_command._run_tasks_async(argparse.Namespace(tasks_action="sync", prune=True)) == 0
    assert {task_id: task.follower_account for task_id, task in repo.tasks.items()} == {
        "steady-alice": "alice",
        "steady-bob": "bob",
    }
    assert all(task.version == 2 and task.status.value == "active" for task in repo.tasks.values())
