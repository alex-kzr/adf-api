"""Exercise the deployed Alembic entrypoint over existing synthetic data."""

from pathlib import Path

from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import text

import adf_api
from adf_api.config import Settings
from adf_api.db import Database
from adf_api.main import create_app


def test_upgrade_preserves_project_and_completed_command(tmp_path, monkeypatch):
    url = f"sqlite+pysqlite:///{(tmp_path / 'migration.db').as_posix()}"
    monkeypatch.setenv("DATABASE_URL", url)
    for key in (
        "ADF_DB_PASSWORD_FILE",
        "ADF_ADMIN_TOKEN_FILE",
        "ADF_ORCHESTRATOR_TOKEN_FILE",
        "ADF_WORKER_TOKEN_FILE",
    ):
        monkeypatch.delenv(key, raising=False)
    config = Config()
    config.set_main_option(
        "script_location", str(Path(adf_api.__file__).parent / "migrations")
    )
    command.upgrade(config, "0001_control_plane")
    database = Database(url)
    try:
        with database.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO projects (id, revision, created_at, name, repo_path, data) "
                    "VALUES ('synthetic', 1, '2026-01-01', 'synthetic', '/synthetic', '{}')"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO idempotency (key, request_hash, response, created_at) "
                    "VALUES ('admin:/api/workflows:old-key', :hash, '{}', '2026-01-01')"
                ),
                {"hash": "a" * 64},
            )
        command.upgrade(config, "head")
        settings = Settings(
            database_url=url,
            admin_token="synthetic-admin",
            orchestrator_token="synthetic-orchestrator",
            worker_token="synthetic-worker",
            allowed_roots=("/synthetic",),
        )
        with TestClient(create_app(settings, database)) as client:
            ready = client.get("/readyz")
            assert ready.status_code == 200
            assert ready.json()["database_ready"] is True
            assert ready.json()["runtime_ready"] is False
            response = client.post(
                "/api/idempotency/fence",
                headers={"Authorization": "Bearer synthetic-admin"},
                json={"method": "POST", "path": "/api/workflows", "key": "old-key"},
            )
            assert response.status_code == 200
            assert response.json() == {"status": "completed"}
        with database.engine.connect() as connection:
            assert connection.scalar(text("SELECT version_num FROM alembic_version")) == (
                "0003_human_review"
            )
            assert connection.scalar(text("SELECT name FROM projects WHERE id='synthetic'")) == (
                "synthetic"
            )
            assert connection.scalar(text("SELECT COUNT(*) FROM idempotency")) == 1
    finally:
        database.engine.dispose()
