#!/usr/bin/env python3
"""Add a commit of upstream zenoh, renamed to honez, to the branch `upstream`.

The branch `upstream` holds the trees of upstream zenoh that the fork takes,
each renamed by rename_to_honez.py. Its commit for an upstream commit has the
renamed tree, and two parents: the previous commit of the branch, and the
upstream commit. `main` merges the branch: the merge base is the previous
renamed tree, so both sides of the merge have the same rename, and git shows
only the conflicts of real changes (PEPPY.md).

Usage: honez-rename/take_upstream.py <upstream commit>
The script changes the local branch `upstream` alone: push it after.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from rename_to_honez import apply, planned_renames  # noqa: E402

BRANCH = "upstream"


def git(repository: Path, *arguments: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repository), *arguments],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def branch_head(repository: Path, branch: str) -> str | None:
    result = subprocess.run(
        ["git", "-C", str(repository), "rev-parse", "--verify", "--quiet", f"refs/heads/{branch}"],
        capture_output=True,
        text=True,
    )
    return result.stdout.strip() or None


def is_ancestor(repository: Path, commit: str, descendant: str) -> bool:
    return (
        subprocess.run(
            ["git", "-C", str(repository), "merge-base", "--is-ancestor", commit, descendant],
        ).returncode
        == 0
    )


def renamed_tree(repository: Path, commit: str) -> str:
    """The tree of `commit`, renamed to honez, written to the object store."""
    with tempfile.TemporaryDirectory() as directory:
        worktree = Path(directory) / "tree"
        git(repository, "worktree", "add", "--quiet", "--detach", str(worktree), commit)
        try:
            apply(worktree, planned_renames(worktree))
            git(worktree, "add", "--all")
            return git(worktree, "write-tree")
        finally:
            git(repository, "worktree", "remove", "--force", str(worktree))


def take_upstream(repository: Path, upstream_commit: str, branch: str = BRANCH) -> str:
    """Add the commit of `upstream_commit` to `branch`, and give its id.

    With no `branch` yet, the commit starts it, with `upstream_commit` as its
    only parent.
    """
    upstream_commit = git(repository, "rev-parse", "--verify", f"{upstream_commit}^{{commit}}")
    previous = branch_head(repository, branch)
    if previous is not None and is_ancestor(repository, upstream_commit, previous):
        raise SystemExit(f"{branch} already has the upstream commit {upstream_commit}")

    tree = renamed_tree(repository, upstream_commit)
    parents = [previous, upstream_commit] if previous is not None else [upstream_commit]
    message = (
        f"Upstream eclipse-zenoh/zenoh@{upstream_commit[:8]}, renamed to honez\n\n"
        f"The tree of eclipse-zenoh/zenoh at {upstream_commit},\n"
        "renamed by honez-rename/rename_to_honez.py of main (PEPPY.md).\n"
    )
    parent_arguments = [argument for parent in parents for argument in ("-p", parent)]
    commit = git(repository, "commit-tree", tree, *parent_arguments, "-m", message)
    # The update fails when another command moved the branch in the meantime.
    git(repository, "update-ref", f"refs/heads/{branch}", commit, previous or "")
    return commit


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("upstream_commit", help="the upstream commit, for example upstream/main")
    arguments = parser.parse_args()
    repository = Path(git(Path("."), "rev-parse", "--show-toplevel"))
    commit = take_upstream(repository, arguments.upstream_commit)
    print(f"{BRANCH} is at {commit}. Push it with `git push origin {BRANCH}`.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
