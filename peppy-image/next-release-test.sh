#!/usr/bin/env bash
# Tests peppy-image/next-release.sh against a scratch remote with the tags of
# each case.
# Usage: peppy-image/next-release-test.sh
set -euo pipefail

script=$(cd "$(dirname "$0")" && pwd)/next-release.sh
# The configuration of the host (a signing key, a default for tags) must not
# change what the cases make.
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
failures=0

git_() { git -c user.name=test -c user.email=test@example.invalid -c init.defaultBranch=main "$@"; }

# A clone whose workspace has the version $1, with two commits, and an empty
# bare remote `origin`. Prints the directory of the clone.
fresh() {
  local dir=$scratch/$RANDOM$RANDOM
  git_ init -q --bare "$dir/origin.git"
  git_ init -q "$dir/work"
  printf '[workspace.package]\nversion = "%s"\n' "$1" > "$dir/work/Cargo.toml"
  git_ -C "$dir/work" add Cargo.toml
  git_ -C "$dir/work" commit -q -m one
  git_ -C "$dir/work" commit -q --allow-empty -m two
  git_ -C "$dir/work" remote add origin "$dir/origin.git"
  echo "$dir/work"
}

# Pushes the tag $2 on the commit $3 of the clone $1: annotated when $4 is `a`.
tag() {
  if [[ ${4:-} == a ]]; then
    git_ -C "$1" tag -a "$2" -m "$2" "$3"
  else
    git_ -C "$1" tag "$2" "$3"
  fi
  git_ -C "$1" push -q origin "refs/tags/$2"
}

expect() {
  local name=$1 work=$2 want=$3 got
  if [[ $# == 3 && $want == release=* ]]; then
    want+=$'\n'"revision=$(git -C "$work" rev-parse HEAD)"$'\nimage=ghcr.io/peppy-bot/honez'
  fi
  if got=$(cd "$work" && "$script" "${4:-next}" 2>&1); then :; else got="exit $?: $got"; fi
  if [[ $got == "$want" ]]; then
    echo "ok: $name"
  else
    echo "FAILED: $name"$'\n'"  want: ${want//$'\n'/ | }"$'\n'"  got:  ${got//$'\n'/ | }"
    failures=$((failures + 1))
  fi
}

work=$(fresh 1.10.2)
expect "a version with no tag starts at 1, with no notes start" "$work" \
  $'release=1.10.2-1\nprevious='

work=$(fresh 1.10.2)
tag "$work" 1.10.2 HEAD~1 a
expect "the first release of a version starts its notes at the upstream tag" "$work" \
  $'release=1.10.2-1\nprevious=1.10.2'

work=$(fresh 1.10.2)
tag "$work" 1.10.2 HEAD~1 a
tag "$work" 1.10.2-1 HEAD~1 a
tag "$work" 1.10.2-2 HEAD~1 a
tag "$work" 1.10.2-10 HEAD~1 a
expect "the next release follows the newest by number, not by text" "$work" \
  $'release=1.10.2-11\nprevious=1.10.2-10'

work=$(fresh 1.10.2)
tag "$work" 1.10.2-3 HEAD~1
expect "a lightweight release counts too" "$work" \
  $'release=1.10.2-4\nprevious=1.10.2-3'

work=$(fresh 1.10.2)
tag "$work" 1.10.2-02 HEAD~1
tag "$work" 1.10.2-rc.1 HEAD~1
tag "$work" 1.10.20-5 HEAD~1
tag "$work" 1.10.2-1x HEAD~1
expect "tags that are not releases of the version do not count" "$work" \
  $'release=1.10.2-1\nprevious='

work=$(fresh 1.11.0)
tag "$work" 1.10.2-4 HEAD~1
expect "a new version of the workspace starts again at 1" "$work" \
  $'release=1.11.0-1\nprevious='

work=$(fresh 1.10.2)
tag "$work" 1.10.2-1 HEAD~1 a
tag "$work" 1.10.2-2 HEAD a
expect "HEAD that already is the newest release stops the script" "$work" \
  "exit 1: ::error::$(git -C "$work" rev-parse HEAD) already is the release 1.10.2-2"

work=$(fresh 1.10.2)
tag "$work" 1.10.2-1 HEAD a
tag "$work" 1.10.2-2 HEAD~1 a
expect "HEAD that is an older release gets a new one" "$work" \
  $'release=1.10.2-3\nprevious=1.10.2-2'

work=$(fresh 1.10)
expect "a version of the workspace with two numbers stops the script" "$work" \
  "exit 1: ::error::The version of the workspace, 1.10, is not <major>.<minor>.<patch>"

work=$(fresh 1.10.2)
for number in 1 2 3 4 5; do
  release="1.10.2-$number"
  tag "$work" "$release" HEAD~1 a
  image=honez
  if (( number <= 3 )); then image=zenoh; fi
  expect "rebuild $release from its commit" "$work" \
    "release=$release"$'\n'"revision=$(git -C "$work" rev-parse HEAD~1)"$'\n'"image=ghcr.io/peppy-bot/$image" "$release"
done
expect "a branch cannot select a build" "$work" "exit 1: ::error::Unknown release main" main
work=$(fresh 1.10.2)
expect "a missing tag stops the rebuild" "$work" "exit 1: ::error::Missing annotated release tag 1.10.2-5" 1.10.2-5

if (( failures > 0 )); then
  echo "$failures case(s) failed" >&2
  exit 1
fi
