"""Offline PostgreSQL DDL compilation and isolated additive SQLite migration."""

import importlib
from io import StringIO

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import inspect, text

from adf_api.db import Database


def revisions():
    return (
        importlib.import_module("adf_api.migrations.versions.0001_control_plane"),
        importlib.import_module("adf_api.migrations.versions.0002_source_capsules"),
    )


def test_additive_migration_preserves_existing_rows() -> None:
    database = Database("sqlite+pysqlite:///:memory:")
    first, second = revisions()
    try:
        with database.engine.begin() as connection:
            context = MigrationContext.configure(connection)
            with Operations.context(context):
                first.upgrade()
                connection.execute(
                    text(
                        "INSERT INTO projects (id,revision,created_at,name,repo_path,data) VALUES ('synthetic',1,'2026-01-01','synthetic','/synthetic','{}')"
                    )
                )
                second.upgrade()
            assert connection.scalar(text("SELECT COUNT(*) FROM projects")) == 1
            tables = inspect(connection).get_table_names()
            assert "review_capsules" in tables
            assert "source_disclosure_grants" in tables
            assert {
                column["name"]
                for column in inspect(connection).get_columns(
                    "source_disclosure_grants"
                )
            } == {
                "id",
                "revision",
                "created_at",
                "capsule_id",
                "snapshot_hash",
                "snapshot",
                "expires_at",
                "revoked_at",
                "invalidated_at",
            }
    finally:
        database.engine.dispose()


def test_postgresql_migration_compiles_offline_without_destructive_ddl() -> None:
    buffer = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    _first, second = revisions()
    assert second.down_revision == "0001_control_plane"
    with Operations.context(context):
        second.upgrade()
        with pytest.raises(RuntimeError, match="retained"):
            second.downgrade()
    sql = buffer.getvalue()
    assert "CREATE TABLE runtime.review_capsules" in sql
    assert "CREATE TABLE control.source_disclosure_grants" in sql
    assert (
        "GRANT SELECT, INSERT, UPDATE ON runtime.review_capsules, control.source_disclosure_grants"
        in sql
    )
    assert "DROP " not in sql
    assert "ALTER ROLE" not in sql
