import pytest
from test_postgres import pg, require_test_database


def test_test_database_requires_matching_actual_target() -> None:
    requested = "postgresql+psycopg://adf_api@127.0.0.1:5432/adf_api_test_fixture"
    require_test_database(requested, requested.replace("@", ":synthetic-password@"))
    for actual in (
        "postgresql+psycopg://adf_api@127.0.0.1:5432/adf",
        "postgresql+psycopg://adf_api@other-host:5432/adf_api_test_fixture",
        "postgresql+psycopg://other-user@127.0.0.1:5432/adf_api_test_fixture",
    ):
        with pytest.raises(RuntimeError):
            require_test_database(requested, actual)
    with pytest.raises(RuntimeError):
        require_test_database(
            "sqlite:///adf_api_test_fixture", "sqlite:///adf_api_test_fixture"
        )
    with pytest.raises(RuntimeError):
        require_test_database("postgresql://host/adf", "postgresql://host/adf")


def test_mismatched_target_is_rejected_before_reading_password_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    monkeypatch.setenv("ADF_TEST_DATABASE_URL", "postgresql://example/adf_api_test")
    monkeypatch.setenv("DATABASE_URL", "postgresql://example/adf")
    monkeypatch.setenv("ADF_DB_PASSWORD_FILE", str(tmp_path / "must-not-be-read"))
    with pytest.raises(RuntimeError, match="explicitly selected test database"):
        next(pg.__wrapped__(tmp_path))
