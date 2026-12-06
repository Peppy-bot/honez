#!/usr/bin/env python3
"""Decide whether a change reaches the code that the tests build.

The jobs `test` and `leaks` of .github/workflows/tests.yml run when it does.
A pull request reaches the code unless each file it changes is metadata: a
file under .github other than the test harness (the code owners, the
templates, the other workflows), or, outside every crate, documentation, the
licence, the notice, `.gitignore`, and the review, agent and editor settings.
A file in a crate (a directory under the root with a Cargo.toml) always
reaches the code: a doctest, an `include_str!` or the manifest of the crate
can read its README. Each push to main, each run by hand, and each pull
request whose diff cannot be read reach the code.

The decision goes to the step output `code` (`true` or `false`) and to the
run summary.
"""

import os
from pathlib import Path, PurePosixPath
import subprocess
import sys


# The files under .github that .github/workflows/tests.yml runs or reads: the
# workflow, the lockfile that pins the commits of its actions, its scripts and
# the local actions. A name that ends with `/` is a directory.
TEST_HARNESS = (
    ".github/workflows/tests.yml",
    ".github/workflows/actions.lock",
    ".github/scripts/",
    ".github/actions/",
)

# The directories of review, agent and editor settings, at any depth.
METADATA_DIRECTORIES = {".claude", ".opencodereview", ".vscode"}

# The files that no build and no test reads, by their lowercase name. A
# Markdown file is metadata too.
METADATA_FILES = {
    "license", "license.txt", "notice", "notice.txt", ".mcp.json", ".gitignore",
}


def is_test_harness(path: str) -> bool:
    """Whether the test workflow runs or reads the file at `path`."""
    return any(
        path.startswith(entry) if entry.endswith("/") else path == entry
        for entry in TEST_HARNESS
    )


def is_metadata(path: str) -> bool:
    """Whether a file outside every crate is one that no build and no test
    reads. Each file that no rule names is not, so it reaches the code."""
    if path.startswith(".github/"):
        return not is_test_harness(path)
    parts = PurePosixPath(path).parts
    if METADATA_DIRECTORIES.intersection(parts):
        return True
    name = parts[-1].lower()
    return name.endswith(".md") or name in METADATA_FILES


def in_crate(path: str, root: Path) -> bool:
    """Whether a directory under the root that holds the file at `path` holds
    a Cargo.toml in the checkout at `root`. The Cargo.toml of the root is the
    workspace, which reads no file of the root but the manifests."""
    return any(
        (root / parent / "Cargo.toml").is_file()
        for parent in PurePosixPath(path).parents
        if parent != PurePosixPath(".")
    )


def changed_files() -> list[str] | None:
    """The paths a pull request touches, or `None` when this run covers
    everything.

    Only a pull request has a base to compare against; a push to main and a
    run by hand have none. A diff that fails and a diff that comes back empty
    read the same way, since a run that cannot tell what changed is a run that
    has to cover all of it. With no rename detection, a moved or deleted file
    counts at its old path too.
    """
    if os.environ.get("GITHUB_EVENT_NAME") != "pull_request":
        return None
    base = os.environ.get("BASE_SHA", "")
    if not base:
        return None
    diff = subprocess.run(
        ["git", "diff", "--no-renames", "--name-only", f"{base}...HEAD"],
        capture_output=True,
        text=True,
    )
    if diff.returncode:
        print(
            f"::warning::diffing against {base} failed, so this run runs every "
            f"test:\n{diff.stderr.strip()}",
            flush=True,
        )
        return None
    return [line for line in diff.stdout.splitlines() if line] or None


def decide(changed: list[str] | None, root: Path) -> tuple[bool, str]:
    """Whether the change reaches the code, and the reason the run summary
    gives."""
    if changed is None:
        return True, "this run has no pull request diff to narrow it"
    for path in changed:
        if in_crate(path, root) or not is_metadata(path):
            return True, f"`{path}` can reach the code"
    return False, "this pull request changes only metadata"


def main() -> int:
    code, reason = decide(changed_files(), Path("."))
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        output.write(f"code={'true' if code else 'false'}\n")
    verdict = "The tests run" if code else "The tests and the leak check are skipped"
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        summary.write(f"{verdict}: {reason}.\n")
    print(f"{verdict}: {reason}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
