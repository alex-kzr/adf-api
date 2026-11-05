import pytest
from test_postgres import require_test_database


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
