"""Review the grants in the PostgreSQL migration chain without a database."""

import importlib
import re
from io import StringIO

from alembic.migration import MigrationContext
from alembic.operations import Operations


def test_postgres_migration_grants_are_confined_to_the_api_role() -> None:
    sql = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": sql}
    )
    with Operations.context(context):
        for name in ("0001_control_plane", "0002_source_capsules", "0003_human_review"):
            importlib.import_module(f"adf_api.migrations.versions.{name}").upgrade()

    statements = re.findall(r"GRANT [^;]+", sql.getvalue())
    expected = ["GRANT SELECT ON TABLE public.alembic_version TO adf_api"]
    for schema in ("control", "runtime", "audit"):
        expected.extend(
            [
                f"GRANT USAGE ON SCHEMA {schema} TO adf_api",
                f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO adf_api",
                f"GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {schema} TO adf_api",
            ]
        )
    expected.append(
        "GRANT SELECT, INSERT, UPDATE ON runtime.review_capsules, "
        "control.source_disclosure_grants TO adf_api"
    )
    assert statements == expected
    assert sql.getvalue().index("CREATE TABLE runtime.human_pilots") > sql.getvalue().rindex("GRANT ")
    assert "ALTER ROLE" not in sql.getvalue()
