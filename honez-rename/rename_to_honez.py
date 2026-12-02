#!/usr/bin/env python3
"""Rename a git tree of zenoh to honez.

honez is the fork of Eclipse zenoh by Peppy, with its own names: each crate
`zenoh-<x>` is `honez-<x>`, the crate `zenoh` is `honez`, and the binary
`zenohd` is `honezd`. This script makes that rename on the files that git
tracks in a tree:

- on a tree of upstream zenoh, for the branch `upstream` (PEPPY.md);
- on the tree of `main`, with `--check`, where it must find nothing to rename.

The script renames:

- each directory whose name starts with `zenoh`, each file whose name is a
  crate name (`zenohd.service`), and each module file `zenoh.rs`;
- each crate name: the names of the packages of the tree that start with
  `zenoh` (in kebab and snake case), the names of the directories that start
  with `zenoh-`, and `zenohd`;
- the bare name `zenoh` where it names the crate `zenoh` or the module
  `zenoh` of the protocol crates: before `::`, in a `use` declaration, after
  `mod` or `extern crate`, and in the dependency, feature, package and path
  values of the manifests and of the lock file;
- the prefixes of the plugin and backend libraries (`zenoh_plugin_`,
  `zenoh_backend_`), which honezd and the storage manager search for.

It keeps the names of the Zenoh protocol: the types (`ZenohId`), the
environment variables (`ZENOH_*`), the encodings (`zenoh/bytes`), the key
expressions, the QUIC protocol names, the text that names Zenoh, and each URL.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import tomllib
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum, auto
from pathlib import Path

OLD = "zenoh"
NEW = "honez"

# The script, its tests and the notes of the fork name the old names on
# purpose: the rename never touches them.
KEPT_PATHS = ("honez-rename/", "PEPPY.md")

# The characters of a Rust identifier, and of a crate name (which can also
# hold a hyphen).
IDENTIFIER_CHARACTERS = "A-Za-z0-9_"
CRATE_NAME_CHARACTERS = "A-Za-z0-9_-"

URL = re.compile(r"https?://[^\s\"'<>()\[\]`]+")

UPSTREAM_REPOSITORY = "https://github.com/eclipse-zenoh/zenoh"
FORK_REPOSITORY = "https://github.com/Peppy-bot/honez"


class FileKind(Enum):
    RUST = auto()
    MANIFEST = auto()
    LOCK = auto()
    OTHER = auto()


def file_kind(path: str) -> FileKind:
    name = path.rsplit("/", 1)[-1]
    if name.endswith(".rs"):
        return FileKind.RUST
    if name == "Cargo.toml":
        return FileKind.MANIFEST
    if name == "Cargo.lock":
        return FileKind.LOCK
    return FileKind.OTHER


def renamed_word(word: str) -> str:
    """`word` with its leading `zenoh` replaced by `honez`."""
    assert word.startswith(OLD), word
    return NEW + word[len(OLD) :]


def bare_zenoh() -> re.Pattern[str]:
    """The identifier `zenoh` alone, not a part of a longer identifier."""
    return re.compile(
        rf"(?<![{IDENTIFIER_CHARACTERS}]){OLD}(?![{IDENTIFIER_CHARACTERS}])"
    )


class Renamer:
    """The rename of the text and of the paths of one tree."""

    def __init__(self, crate_names: list[str]) -> None:
        # The longest name first, so that `zenoh-link-tcp` is not read as
        # `zenoh-link` and a rest.
        # `(?!)` matches nothing: a tree with no crate of zenoh.
        alternatives = "|".join(
            re.escape(name) for name in sorted(crate_names, key=len, reverse=True)
        ) or "(?!)"
        self.crate_name = re.compile(
            rf"(?<![{CRATE_NAME_CHARACTERS}])({alternatives})(?![{CRATE_NAME_CHARACTERS}])"
        )

    def text(self, text: str, kind: FileKind) -> str:
        if kind is FileKind.MANIFEST:
            text = rename_repository(text)
        return outside_urls(text, lambda part: self._text_without_urls(part, kind))

    def path(self, path: str) -> str:
        *directories, file_name = path.split("/")
        renamed_directories = [
            renamed_word(directory) if directory.startswith(OLD) else directory
            for directory in directories
        ]
        if file_name == f"{OLD}.rs":
            renamed_file_name = f"{NEW}.rs"
        else:
            renamed_file_name = self._crate_names(file_name)
        return "/".join([*renamed_directories, renamed_file_name])

    def _text_without_urls(self, text: str, kind: FileKind) -> str:
        text = self._crate_names(text)
        text = rename_library_prefixes(text)
        text = rename_paths(text)
        text = rename_cargo_package_arguments(text)
        if kind is FileKind.RUST:
            text = rename_rust_declarations(text)
        if kind is FileKind.MANIFEST:
            text = rename_manifest_values(text)
        if kind is FileKind.LOCK:
            text = rename_lock_names(text)
        return text

    def _crate_names(self, text: str) -> str:
        return self.crate_name.sub(lambda match: renamed_word(match[1]), text)


def outside_urls(text: str, rename: Callable[[str], str]) -> str:
    """`text` with `rename` applied to each part that is not a URL."""
    parts = []
    end_of_last_url = 0
    for url in URL.finditer(text):
        parts.append(rename(text[end_of_last_url : url.start()]))
        parts.append(url[0])
        end_of_last_url = url.end()
    parts.append(rename(text[end_of_last_url:]))
    return "".join(parts)


def rename_repository(text: str) -> str:
    """The `repository` of a manifest: the fork, not upstream."""
    return re.sub(
        rf'(repository[ \t]*=[ \t]*)"{re.escape(UPSTREAM_REPOSITORY)}"',
        rf'\1"{FORK_REPOSITORY}"',
        text,
    )


def rename_library_prefixes(text: str) -> str:
    """`zenoh_plugin_` and `zenoh_backend_`, also in `libzenoh_plugin_rest.so`."""
    return re.sub(
        rf"(?<![A-Za-z0-9])(lib)?{OLD}_(plugin|backend)_", rf"\1{NEW}_\2_", text
    )


def rename_paths(text: str) -> str:
    """`zenoh::` in a path of Rust, and the binaries that cargo gives to a test.

    A path can be in code, in a comment or in a string. A binary of a crate is
    `CARGO_BIN_EXE_<binary>` (`env!("CARGO_BIN_EXE_zenohd")`).
    """
    text = re.sub(rf"(?<![{IDENTIFIER_CHARACTERS}]){OLD}(?=::)", NEW, text)
    return text.replace(f"CARGO_BIN_EXE_{OLD}", f"CARGO_BIN_EXE_{NEW}")


def rename_cargo_package_arguments(text: str) -> str:
    """`cargo ... -p zenoh`, and `package(zenoh)` of a nextest filter."""
    text = re.sub(
        rf"((?:-p|--package)(?:[ \t]+|=)){OLD}(?![{CRATE_NAME_CHARACTERS}])",
        rf"\1{NEW}",
        text,
    )
    return text.replace(f"package({OLD})", f"package({NEW})")


USE_DECLARATION = re.compile(
    r"^[ \t]*(?:pub(?:\([^)]*\))?[ \t]+)?use[ \t][^;]*;", re.MULTILINE
)


def rename_rust_declarations(text: str) -> str:
    """`zenoh` in a `use` declaration, after `mod` and `extern crate`, and as a prefix.

    In a `use` declaration, `zenoh` names the crate or the module `zenoh` of
    the protocol crates (`use zenoh_protocol::{zenoh, network}`), or an alias
    of one (`self as zenoh`). A variable called `zenoh` stays.
    """
    text = USE_DECLARATION.sub(
        lambda declaration: bare_zenoh().sub(NEW, declaration[0]), text
    )
    text = re.sub(
        rf"(?<![{IDENTIFIER_CHARACTERS}])(mod|extern[ \t]+crate)([ \t]+){OLD}(?![{IDENTIFIER_CHARACTERS}])",
        rf"\1\2{NEW}",
        text,
    )
    # The prefix of the features of the crate in the text that checks that a
    # plugin and its host are built alike (`concat_enabled_features!`), and
    # in the features of that text that a test expects (`" zenoh/unstable"`).
    text = re.sub(rf'(prefix[ \t]*=[ \t]*)"{OLD}"', rf'\1"{NEW}"', text)
    return text.replace(f'" {OLD}/', f'" {NEW}/')


# A value of a manifest with no space in it: a name, a path or a feature.
MANIFEST_WORD = re.compile(r'"([^"\s]*)"')


def rename_manifest_values(text: str) -> str:
    """The crate `zenoh` in a manifest: a dependency, a member, a feature, a package or a path."""
    # A dependency, `zenoh = { ... }`, and its table, `[dependencies.zenoh]`.
    text = re.sub(rf"^([ \t]*){OLD}([ \t]*=)", rf"\1{NEW}\2", text, flags=re.MULTILINE)
    text = re.sub(
        rf"^(\[[^\]\n]*\.){OLD}(\])", rf"\1{NEW}\2", text, flags=re.MULTILINE
    )
    # Each part of a value that is the crate or its directory: `"zenoh"`,
    # `"../zenoh"`, `"zenoh/unstable"`, `"zenoh?/unstable"`, `"dep:zenoh"`.
    return MANIFEST_WORD.sub(
        lambda match: '"' + "/".join(renamed_manifest_part(part) for part in match[1].split("/")) + '"',
        text,
    )


def renamed_manifest_part(part: str) -> str:
    if part in (OLD, f"{OLD}?", f"dep:{OLD}"):
        return part.replace(OLD, NEW)
    return part


def rename_lock_names(text: str) -> str:
    """The package `zenoh` in the lock file: `name = "zenoh"`, `"zenoh 1.10.2"`."""
    return re.sub(rf'"{OLD}(["\s])', rf'"{NEW}\1', text)


def tracked_files(root: Path) -> list[str]:
    output = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z"],
        check=True,
        capture_output=True,
    ).stdout
    return sorted(path for path in output.decode().split("\0") if path)


def is_kept(path: str) -> bool:
    return any(
        path == kept or (kept.endswith("/") and path.startswith(kept))
        for kept in KEPT_PATHS
    )


def crate_names(root: Path, files: list[str]) -> list[str]:
    """The names that the rename changes wherever they stand alone.

    The packages of the tree whose name starts with `zenoh` or `honez`, in
    kebab and in snake case (the name of their library), and the directories
    whose name starts with `zenoh-` or `honez-`, each with `zenoh` first. The
    names of a renamed tree are the same as before its rename, so `--check`
    finds the old names that a change brings back into it. The bare `zenoh`
    is not one of them: it is also a word of the text, of the encodings and
    of the key expressions, so other rules rename it where it names the crate.
    """
    names = set()
    for path in files:
        if path.rsplit("/", 1)[-1] != "Cargo.toml":
            continue
        manifest = tomllib.loads((root / path).read_text(encoding="utf-8"))
        package_name = manifest.get("package", {}).get("name", "")
        if package_name.startswith((OLD, NEW)):
            old_name = OLD + package_name[len(OLD) :]
            names.update({old_name, old_name.replace("-", "_")})
        for directory in path.split("/")[:-1]:
            if directory.startswith((f"{OLD}-", f"{NEW}-")):
                names.add(OLD + directory[len(OLD) :])
    names.discard(OLD)
    return sorted(names)


@dataclass(frozen=True)
class Rename:
    """The change of one file: its new path, and its new text or new link
    target if it changes."""

    path: str
    new_path: str
    new_text: str | None = None
    new_link_target: str | None = None


def planned_renames(root: Path) -> list[Rename]:
    files = [path for path in tracked_files(root) if not is_kept(path)]
    renamer = Renamer(crate_names(root, files))
    renames = []
    for path in files:
        rename = planned_rename(root, path, renamer)
        if rename is not None:
            renames.append(rename)
    return renames


def planned_rename(root: Path, path: str, renamer: Renamer) -> Rename | None:
    """The change of the file `path`, or `None` when it keeps its path and content."""
    full_path = root / path
    new_path = renamer.path(path)
    if full_path.is_symlink():
        # A link keeps its target, with the path of the target renamed.
        target = os.readlink(full_path)
        new_target = renamer.path(target)
        new_link_target = new_target if new_target != target else None
        if new_path == path and new_link_target is None:
            return None
        return Rename(path, new_path, new_link_target=new_link_target)

    new_text = None
    text = read_text(full_path)
    if text is not None:
        renamed_text = renamer.text(text, file_kind(path))
        if renamed_text != text:
            new_text = renamed_text
    if new_path == path and new_text is None:
        return None
    return Rename(path, new_path, new_text=new_text)


def read_text(path: Path) -> str | None:
    """The text of `path`, or `None` for a binary file."""
    data = path.read_bytes()
    if b"\0" in data:
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def apply(root: Path, renames: list[Rename]) -> None:
    for rename in renames:
        if rename.new_text is not None:
            # newline="" keeps the line ends of the file as they are.
            with open(root / rename.path, "w", encoding="utf-8", newline="") as file:
                file.write(rename.new_text)
        if rename.new_link_target is not None:
            (root / rename.path).unlink()
            os.symlink(rename.new_link_target, root / rename.path)
        if rename.new_path != rename.path:
            os.renames(root / rename.path, root / rename.new_path)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "root", type=Path, nargs="?", default=Path("."), help="the root of the git tree"
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="change nothing, and fail when the tree has a name to rename",
    )
    arguments = parser.parse_args()

    renames = planned_renames(arguments.root)
    if not arguments.check:
        apply(arguments.root, renames)
        print(f"Renamed {len(renames)} files to honez. Stage them with `git add -A`.")
        return 0

    for rename in renames:
        changes = []
        if rename.new_path != rename.path:
            changes.append(f"moves to {rename.new_path}")
        if rename.new_text is not None:
            changes.append("has zenoh names in its text")
        if rename.new_link_target is not None:
            changes.append(f"links to {rename.new_link_target}")
        print(f"{rename.path}: {', '.join(changes)}")
    if renames:
        print(
            f"{len(renames)} files have zenoh names: run "
            "honez-rename/rename_to_honez.py on the tree (PEPPY.md)."
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
