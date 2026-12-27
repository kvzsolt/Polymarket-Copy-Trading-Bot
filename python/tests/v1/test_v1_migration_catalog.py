"""Deterministic ordered v1 migration catalog contracts."""

from __future__ import annotations

from pmcopy.storage.postgres.v1_migration_runner import V1MigrationCatalog


def test_catalog_lists_every_sql_migration_in_immutable_order() -> None:
    """Apply additive migration files by filename-derived identity."""

    migrations = V1MigrationCatalog().migrations()

    assert tuple(migration.migration_id for migration in migrations) == (
        "20260808_01_copy_tasks_and_reentry_locks",
        "20260811_02_copy_task_execution_lifecycle",
        "20260811_03_control_plane",
        "20260908_04_task_sell_recovery_scope",
        "20260908_05_economic_intent_lookup",
        "20260908_06_partial_protective_layers",
        "20260908_07_fill_fee_evidence",
        "20260916_08_position_lifecycle",
        "20260916_09_redemption_attempts",
        "20260916_10_auto_trader",
        "20260917_11_evidence_transaction_outbox",
        "20261011_12_order_submission_identity",
        "20261011_13_account_execution_leases",
        "20261226_14_account_day_equity",
    )
    assert all(migration.path.name == f"{migration.migration_id}.sql" for migration in migrations)
