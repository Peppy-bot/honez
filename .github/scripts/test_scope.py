#!/usr/bin/env python3
"""What `scope.py` lets the tests skip, and what it never lets them skip."""

import contextlib
import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import scope


def git(*arguments, cwd):
    """Run git in `cwd` with no configuration of the host, so a signing key
    or a hook of the machine that runs the tests changes nothing."""
    environment = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "CI",
        "GIT_AUTHOR_EMAIL": "ci@example.invalid",
        "GIT_COMMITTER_NAME": "CI",
        "GIT_COMMITTER_EMAIL": "ci@example.invalid",
    }
    return subprocess.run(
        ["git", *arguments], cwd=cwd, env=environment, check=True,
        capture_output=True, text=True,
    ).stdout.strip()


class Checkout(unittest.TestCase):
    """A checkout with a workspace at the root and one crate in it."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.write("Cargo.toml", "[workspace]\n")
        self.write("honez/Cargo.toml", "[package]\n")
        self.write("honez/src/lib.rs", "pub fn f() {}\n" * 20)
        self.write("honez/README.md", "# honez\n")
        self.write("README.md", "# The fork\n")

    def write(self, relative, content):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)


class Decide(Checkout):
    def decide(self, changed):
        return scope.decide(changed, self.root)

    def test_a_run_with_no_diff_reaches_the_code(self):
        self.assertTrue(self.decide(None)[0])

    def test_metadata_alone_reaches_no_code(self):
        code, reason = self.decide(
            [
                ".github/CODEOWNERS",
                ".github/workflows/open-code-review.yml",
                ".github/workflows/peppybot-honez.yml",
                ".github/pull_request_template.md",
                ".github/ISSUE_TEMPLATE/bug.yml",
                ".github/release.yml",
                ".opencodereview/rule.json",
                ".claude/settings.json",
                ".mcp.json",
                "README.md",
                "PEPPY.md",
                "LICENSE",
                "NOTICE.md",
                ".gitignore",
            ]
        )
        self.assertFalse(code)
        self.assertIn("metadata", reason)

    def test_the_test_harness_reaches_the_code(self):
        for path in (
            ".github/workflows/tests.yml",
            ".github/workflows/actions.lock",
            ".github/scripts/scope.py",
            ".github/actions/fuzz-coverage/action.yml",
        ):
            with self.subTest(path=path):
                code, reason = self.decide([".github/CODEOWNERS", path])
                self.assertTrue(code)
                self.assertIn(path, reason)

    def test_documentation_in_a_crate_reaches_the_code(self):
        self.assertTrue(self.decide(["README.md", "honez/README.md"])[0])

    def test_a_file_that_no_rule_names_reaches_the_code(self):
        for path in (
            "Cargo.lock",
            "rust-toolchain.toml",
            "DEFAULT_CONFIG.json5",
            ".config/nextest.toml",
            "peppy-image/Dockerfile",
            "license.py",
        ):
            with self.subTest(path=path):
                self.assertTrue(self.decide(["README.md", path])[0])

    def test_the_files_of_a_deleted_crate_reach_the_code(self):
        self.assertTrue(self.decide(["old/Cargo.toml", "old/README.md"])[0])


class ChangedFiles(Checkout):
    """The diff of a pull request, in a repository of its own."""

    def setUp(self):
        super().setUp()
        git("init", "--quiet", "--initial-branch=main", cwd=self.root)
        self.base = self.commit("base")

    def commit(self, message):
        git("add", "--all", cwd=self.root)
        git("commit", "--quiet", "--allow-empty", "--message", message, cwd=self.root)
        return git("rev-parse", "HEAD", cwd=self.root)

    def changed(self, base, event="pull_request"):
        environment = {"GITHUB_EVENT_NAME": event, "BASE_SHA": base}
        with contextlib.chdir(self.root), mock.patch.dict(os.environ, environment):
            return scope.changed_files()

    def test_a_moved_file_counts_at_its_old_and_its_new_path(self):
        git("mv", "honez/src/lib.rs", "lib.rs", cwd=self.root)
        self.commit("move")
        self.assertEqual(sorted(self.changed(self.base)), ["honez/src/lib.rs", "lib.rs"])

    def test_a_deleted_file_counts_at_its_path(self):
        git("rm", "--quiet", "honez/src/lib.rs", cwd=self.root)
        self.commit("delete")
        self.assertEqual(self.changed(self.base), ["honez/src/lib.rs"])

    def test_only_a_pull_request_with_a_base_has_a_diff(self):
        self.write("README.md", "# The fork, edited\n")
        self.commit("edit")
        self.assertEqual(self.changed(self.base), ["README.md"])
        self.assertIsNone(self.changed(self.base, event="push"))
        self.assertIsNone(self.changed(self.base, event="workflow_dispatch"))
        self.assertIsNone(self.changed(""))

    def test_an_empty_diff_covers_everything(self):
        self.commit("nothing")
        self.assertIsNone(self.changed(self.base))

    def test_a_base_that_cannot_be_read_covers_everything(self):
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            self.assertIsNone(self.changed("0" * 40))
        self.assertIn("::warning::", printed.getvalue())


class Main(Checkout):
    def run_main(self, changed):
        runner_temp = tempfile.TemporaryDirectory()
        self.addCleanup(runner_temp.cleanup)
        output = Path(runner_temp.name) / "output"
        summary = Path(runner_temp.name) / "summary"
        environment = {"GITHUB_OUTPUT": str(output), "GITHUB_STEP_SUMMARY": str(summary)}
        with (
            contextlib.chdir(self.root),
            mock.patch.dict(os.environ, environment),
            mock.patch.object(scope, "changed_files", return_value=changed),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(scope.main(), 0)
        return output.read_text(), summary.read_text()

    def test_a_metadata_change_tells_the_workflow_to_skip_the_tests(self):
        output, summary = self.run_main([".github/CODEOWNERS"])
        self.assertEqual(output, "code=false\n")
        self.assertIn("skipped", summary)

    def test_a_change_of_the_code_tells_the_workflow_to_run_the_tests(self):
        output, summary = self.run_main(["honez/src/lib.rs"])
        self.assertEqual(output, "code=true\n")
        self.assertIn("`honez/src/lib.rs` can reach the code", summary)


if __name__ == "__main__":
    unittest.main(verbosity=2)
