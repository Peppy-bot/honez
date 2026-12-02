"""Tests of take_upstream.py: `python3 -m unittest discover honez-rename`."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

from rename_to_honez import apply, planned_renames  # noqa: E402
from take_upstream import take_upstream  # noqa: E402

# A git with no configuration of the user or of the system, and a fixed author.
ISOLATED_GIT = {
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_AUTHOR_NAME": "Test",
    "GIT_AUTHOR_EMAIL": "test@example.com",
    "GIT_COMMITTER_NAME": "Test",
    "GIT_COMMITTER_EMAIL": "test@example.com",
}

# Lines far enough apart that a change of one does not touch the context of
# a change of the other.
FILLER = "".join(f"// line {number}\n" for number in range(20))

UPSTREAM_LIB = f"use zenoh_buffers::ZBuf;\n{FILLER}pub fn version() -> u8 {{\n    1\n}}\n"


def run_git(repository: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repository), *arguments], capture_output=True, text=True
    )


def git(repository: Path, *arguments: str) -> str:
    result = run_git(repository, *arguments)
    if result.returncode != 0:
        raise AssertionError(f"git {' '.join(arguments)}: {result.stderr}")
    return result.stdout.strip()


class TakeUpstreamTest(unittest.TestCase):
    """The branch `upstream` makes a merge of upstream see the rename on both sides."""

    def setUp(self) -> None:
        environment = mock.patch.dict(os.environ, ISOLATED_GIT)
        environment.start()
        self.addCleanup(environment.stop)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repository = Path(directory.name)

        git(self.repository, "init", "--quiet", "--initial-branch=zenoh-main")
        self.write("Cargo.toml", '[workspace]\nmembers = ["zenoh", "commons/zenoh-buffers"]\n')
        self.write(
            "zenoh/Cargo.toml",
            '[package]\nname = "zenoh"\n\n[dependencies]\n'
            'zenoh-buffers = { path = "../commons/zenoh-buffers" }\n',
        )
        self.write("zenoh/src/lib.rs", UPSTREAM_LIB)
        self.write("commons/zenoh-buffers/Cargo.toml", '[package]\nname = "zenoh-buffers"\n')
        self.write("commons/zenoh-buffers/src/lib.rs", "pub struct ZBuf;\npub struct ZSlice;\n")
        self.first_upstream = self.commit("upstream: first")

        # The fork: its own change of upstream, then the rename, then the
        # first commit of the branch `upstream` merged with `-s ours`.
        git(self.repository, "switch", "--quiet", "--create", "main")
        self.write("zenoh/src/lib.rs", UPSTREAM_LIB.replace("    1\n", "    2\n"))
        self.commit("fork: version 2")
        take_upstream(self.repository, self.first_upstream)
        apply(self.repository, planned_renames(self.repository))
        self.commit("fork: rename to honez")
        git(self.repository, "merge", "--quiet", "-s", "ours", "upstream", "-m", "Merge upstream")

        # Upstream changes a line that names a crate.
        git(self.repository, "switch", "--quiet", "zenoh-main")
        self.write(
            "zenoh/src/lib.rs",
            UPSTREAM_LIB.replace("use zenoh_buffers::ZBuf;", "use zenoh_buffers::{ZBuf, ZSlice};"),
        )
        self.second_upstream = self.commit("upstream: second")
        git(self.repository, "switch", "--quiet", "main")

    def write(self, path: str, text: str) -> None:
        (self.repository / path).parent.mkdir(parents=True, exist_ok=True)
        (self.repository / path).write_text(text)

    def commit(self, message: str) -> str:
        git(self.repository, "add", "--all")
        git(self.repository, "commit", "--quiet", "--message", message)
        return git(self.repository, "rev-parse", "HEAD")

    def test_a_merge_of_the_branch_upstream_has_no_conflict(self) -> None:
        previous = git(self.repository, "rev-parse", "upstream")
        commit = take_upstream(self.repository, self.second_upstream)

        self.assertEqual(
            git(self.repository, "rev-list", "--parents", "-n", "1", commit).split()[1:],
            [previous, self.second_upstream],
        )
        self.assertEqual(
            git(self.repository, "show", f"{commit}:honez/src/lib.rs"),
            UPSTREAM_LIB.replace("use zenoh_buffers::ZBuf;", "use honez_buffers::{ZBuf, ZSlice};").strip(),
        )

        git(self.repository, "merge", "--quiet", "upstream", "-m", "Merge upstream")
        self.assertEqual(
            (self.repository / "honez/src/lib.rs").read_text(),
            UPSTREAM_LIB.replace("use zenoh_buffers::ZBuf;", "use honez_buffers::{ZBuf, ZSlice};").replace(
                "    1\n", "    2\n"
            ),
        )

    def test_a_merge_of_upstream_itself_conflicts(self) -> None:
        merge = run_git(self.repository, "merge", "--quiet", self.second_upstream, "-m", "Merge")
        self.assertNotEqual(merge.returncode, 0)
        git(self.repository, "merge", "--abort")

    def test_refuses_an_upstream_commit_that_the_branch_has(self) -> None:
        with self.assertRaises(SystemExit):
            take_upstream(self.repository, self.first_upstream)


if __name__ == "__main__":
    unittest.main()
