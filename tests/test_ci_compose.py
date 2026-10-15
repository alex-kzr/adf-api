"""Offline CI resource contracts; no Docker or database process is started."""

import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class CiComposeTests(unittest.TestCase):
    def test_database_is_disposable_bounded_and_loopback_only(self):
        model = json.loads((ROOT / "infra/compose.ci.json").read_text(encoding="utf-8"))
        self.assertEqual(model["name"], "adf-api-ci")
        self.assertEqual(set(model["services"]), {"postgres"})
        postgres = model["services"]["postgres"]
        self.assertEqual(postgres["profiles"], ["qa-ci"])
        self.assertEqual(postgres["ports"], ["127.0.0.1:5432:5432"])
        self.assertEqual(postgres["tmpfs"], ["/var/lib/postgresql"])
        self.assertNotIn("volumes", postgres)
        self.assertNotIn("volumes", model)
        self.assertEqual(postgres["mem_limit"], "512m")
        self.assertEqual(postgres["cpus"], 1)
        self.assertEqual(postgres["restart"], "no")
        self.assertEqual(
            postgres["image"],
            "postgres:18.0@sha256:41fc5342eefba6cc2ccda736aaf034bbbb7c3df0fdb81516eba1ba33f360162c",
        )

    def test_workflow_uses_same_explicit_project_and_private_empty_env(self):
        workflow = (ROOT / ".github/workflows/checks.yml").read_text(encoding="utf-8")
        self.assertNotIn("    services:", workflow)
        self.assertEqual(workflow.count("adf-api-ci-${GITHUB_RUN_ID:?"), 2)
        self.assertEqual(workflow.count("--project-name"), 2)
        self.assertEqual(workflow.count('--env-file "$empty"'), 2)
        self.assertEqual(workflow.count("-f infra/compose.ci.json --profile qa-ci"), 2)
        self.assertIn(': > "$empty"', workflow)
        self.assertIn("--no-recreate --wait --wait-timeout 60 postgres", workflow)
        self.assertNotIn("docker run", workflow)
        self.assertNotIn("docker create", workflow)

    def test_cleanup_always_targets_only_own_postgres_without_volume_removal(self):
        workflow = (ROOT / ".github/workflows/checks.yml").read_text(encoding="utf-8")
        self.assertIn("if: always()", workflow)
        self.assertIn('[[ -f "$empty" ]] || exit 0', workflow)
        self.assertIn('"${compose[@]}" stop --timeout 10 postgres', workflow)
        self.assertIn('"${compose[@]}" rm --force postgres', workflow)
        for forbidden in (
            "--volumes",
            "remove-orphans",
            "docker system prune",
            " down",
        ):
            self.assertNotIn(forbidden, workflow)


if __name__ == "__main__":
    unittest.main()
