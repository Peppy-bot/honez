#!/usr/bin/env bash
# Selects the commit and package of a release, as lines for
# $GITHUB_OUTPUT. A tagged rebuild prints the tag (release), its commit
# (revision) and package (image). Releases 1.10.2-1 through 1.10.2-3 use
# the zenoh package. The default selection, next, prints
#   release=<version>-<n>   the tag of the next release
#   revision=<commit>       HEAD
#   image=ghcr.io/peppy-bot/honez
#   previous=<tag>          the tag that its release notes start from
# <version> is the version of the workspace in Cargo.toml, the upstream release
# that the fork is on. <n> is 1 more than the newest release of that version on
# the remote `origin`, or 1 when that version has no release yet. The notes
# start from the newest release of the version, else from the upstream tag
# <version>, else `previous` is empty.
# The script stops when HEAD already is the newest release of the version.
# Usage: peppy-image/next-release.sh [next|<release>]
set -euo pipefail

selection=${1:-next}
case "$selection" in
  next) ;;
  1.10.2-[1-5])
    image=honez
    if [[ "$selection" == 1.10.2-[1-3] ]]; then image=zenoh; fi
    revision=$(git ls-remote --tags origin "refs/tags/$selection^{}" | cut -f1)
    if ! [[ "$revision" =~ ^[0-9a-f]{40}$ ]]; then
      echo "::error::Missing annotated release tag $selection" >&2
      exit 1
    fi
    echo "release=$selection"
    echo "revision=$revision"
    echo "image=ghcr.io/peppy-bot/$image"
    exit 0
    ;;
  *) echo "::error::Unknown release $selection" >&2; exit 1 ;;
esac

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
tags=$(git ls-remote --tags origin "refs/tags/$version*")
while read -r object ref; do
  [[ -n "$ref" ]] || continue
  name=${ref#refs/tags/}
  commit_of[${name%^\{\}}]=$object
done <<< "$tags"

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
echo "revision=$head"
echo "image=ghcr.io/peppy-bot/honez"
