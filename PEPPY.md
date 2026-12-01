# The Peppy fork of zenoh

Peppy-bot/zenoh is a fork of [eclipse-zenoh/zenoh](https://github.com/eclipse-zenoh/zenoh). Peppy, its nodes, the hubs and the routers of the Peppy Platform take zenoh from a release of this fork.

`main` is upstream zenoh and the changes of the fork. A commit of `main` has no effect on a user until it is in a release.

## Tests

Each pull request and each commit of `main` runs the workflow `tests` (`.github/workflows/tests.yml`): the tests of zenoh that the upstream workflow CI runs, on Linux, macOS and Windows, and the memory leak check `ci/valgrind-check`. Its job `all` passes only when all the tests pass. The ruleset "Pull requests into main pass the tests" of the repository requires the check `all` for a merge into `main`.

## Releases

A release is a tag `<version>-<n>` on a commit of `main`, for example `1.10.2-1`:

- `<version>` is the version of the workspace in `Cargo.toml`: the upstream release that the fork is on. The fork does not change it. It changes only when the fork takes a new upstream version.
- `<n>` counts the releases of the fork on that version, from 1.

The crates of a release keep the version `<version>`. Two releases of the same version differ by their tags.

A release does not move: the tag ruleset "Release tags do not move" of the repository blocks the update and the deletion of a tag `<version>-<n>`. Only the workflow makes a release tag; do not push one by hand.

## Make a release

Run the workflow `peppybot/zenoh` by hand on `main`: in the Actions tab, or with `gh workflow run peppybot-zenoh.yml --ref main -R Peppy-bot/zenoh`. The run:

1. takes the next `<n>` (`peppy-image/next-release.sh`), and stops when the commit already is the newest release;
2. builds the image `docker.io/peppybot/zenoh` (`peppy-image/Dockerfile`: zenohd and its REST plugin) for linux/amd64 and linux/arm64, and runs `peppy-image/smoke.sh` on each;
3. pushes the image with the tag `<version>-<n>`, then the git tag, and publishes the GitHub release.

The job summary and the release notes give the pin of the image. To finish a run that failed, re-run its failed jobs: they keep the number of the release.

## Use a release

- Cargo: name the tag for each zenoh crate, for example `zenoh = { git = "https://github.com/Peppy-bot/zenoh", tag = "1.10.2-1" }`. The lockfile holds the commit of the tag.
- Image: pin the tag and the digest, `docker.io/peppybot/zenoh:1.10.2-1@sha256:<digest>`.

## Take upstream changes

Merge upstream into `main` with a pull request. Keep the upstream workflows deleted: `.github/workflows` holds `peppybot-zenoh.yml`, `tests.yml` and `actions.lock` only. When the merge changes the tests of the upstream `ci.yml`, make the same change in `tests.yml`, and run `gh actions-lock` when it adds an action. When the merge changes the version of the workspace, the next release is `<version>-1` of the new version.
