#!/usr/bin/env bash
# Prints the next release of the fork for the commit HEAD, as lines for
# $GITHUB_OUTPUT:
#   release=<version>-<n>   the tag of the next release
#   previous=<tag>          the tag that its release notes start from
# <version> is the version of the workspace in Cargo.toml, the upstream release
# that the fork is on. <n> is 1 more than the newest release of that version on
# the remote `origin`, or 1 when that version has no release yet. The notes
# start from the newest release of the version, else from the upstream tag
# <version>, else `previous` is empty.
# The script stops when HEAD already is the newest release of the version.
# Usage: peppy-image/next-release.sh
set -euo pipefail

version=$(python3 -c 'import tomllib; print(tomllib.load(open("Cargo.toml", "rb"))["workspace"]["package"]["version"])')
if ! [[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "::error::The version of the workspace, $version, is not <major>.<minor>.<patch>" >&2
  exit 1
fi
head=$(git rev-parse HEAD)

# `git ls-remote --tags` gives an annotated tag twice: the tag object, and the
# commit it points to on the line of `<tag>^{}`. A lightweight tag gives its
# commit once. The commit of a tag is the last line of its name.
declare -A commit_of
while read -r object ref; do
  name=${ref#refs/tags/}
  commit_of[${name%^\{\}}]=$object
done < <(git ls-remote --tags origin "refs/tags/$version*")

newest=0
for name in "${!commit_of[@]}"; do
  if [[ $name =~ ^${version//./\\.}-([1-9][0-9]*)$ ]] && (( BASH_REMATCH[1] > newest )); then
    newest=${BASH_REMATCH[1]}
  fi
done

if (( newest > 0 )); then
  previous=$version-$newest
  if [[ ${commit_of[$previous]} == "$head" ]]; then
    echo "::error::$head already is the release $previous" >&2
    exit 1
  fi
elif [[ -v "commit_of[$version]" ]]; then
  previous=$version
else
  previous=
fi

echo "release=$version-$((newest + 1))"
echo "previous=$previous"
