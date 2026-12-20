# honez, the Peppy fork of zenoh

Peppy-bot/honez is a fork of [eclipse-zenoh/zenoh](https://github.com/eclipse-zenoh/zenoh). Peppy and its nodes take honez from the commit of `main` that the lockfiles of peppy hold, and the routers of the Peppy Platform take it from a release of this fork.

`main` is upstream zenoh with the names of honez, and the changes of the fork. A commit of `main` has no effect on a user until the lockfiles of peppy hold it, or a release does.

## Names

honez has its own names for its software, and keeps the names of the Zenoh protocol:

- Each crate `zenoh-<x>` of upstream is `honez-<x>`, the crate `zenoh` is `honez`, and the binary `zenohd` is `honezd`. Each crate has a directory of the same name. A plugin library is `libhonez_plugin_<name>`, and a storage backend library is `libhonez_backend_<name>`: honezd and the storage manager search for these names.
- The module `zenoh` of the protocol crates (the Zenoh messages) is `honez`, because a Rust path to it has the same text as a path to the crate.
- The protocol keeps its names: the types (`ZenohId`), the environment variables (`ZENOH_HOME`, `ZENOH_RUNTIME`), the keys of the configuration, the encodings (`zenoh/bytes`), the key expressions, the QUIC protocol names and the wire protocol. honez talks with the routers and the clients of upstream zenoh.

The script `honez-rename/rename_to_honez.py` makes this rename on a tree of upstream zenoh. It does not change `PEPPY.md` and `honez-rename/`.

## Tests

Each pull request and each commit of `main` runs the workflow `Tests` (`.github/workflows/tests.yml`):

- the tests of zenoh that the upstream workflow CI runs, on Linux, macOS and Windows;
- the memory leak check `ci/valgrind-check`;
- the job `rename`: the tests of `honez-rename/`, and `honez-rename/rename_to_honez.py --check`, which fails when the tree has a zenoh name to rename.

Its first job, `scope`, runs `.github/scripts/scope.py`, which decides whether the change reaches the code that the tests build. A pull request that changes metadata alone (the code owners, the other workflows, the templates, the review, agent and editor settings, and outside every crate the documentation, the licence and `.gitignore`) skips the tests of zenoh and the memory leak check. The jobs `rename` and `lockfile` run on each pull request.

Its job `all` passes when each other job succeeded, or was skipped after `scope` decided that the change reaches no code. The ruleset "Pull requests into main pass the tests" of the repository requires the check `all` for a merge into `main`.

## Change honez and Peppy together

A change of honez that needs a change of its callers in Peppy lands as a pull request set: give the branch of honez and the branch of peppy the same name, and the branch of each hub that changes with them. The rules of a set are in `AGENTS.md` of `peppy-superproject`.

- The CI of the peppy pull request builds peppy, and the honezd that it bundles, with the head of the honez branch, in place of the commit that the lockfiles of peppy hold. The hubs of the set run that build. No release of honez is needed to test the change.
- A new commit of the honez branch makes that CI out of date. The merge-set comment of each pull request of the set says so, and its "Re-run" box runs it again.
- The `merge-set` check keeps the merge button of each pull request of the set blocked. The merge-set bot merges the set from the "Merge" box of that comment: honez first, with a merge commit, then peppy and the rest. Each pull request keeps its own required checks (`all` and `open-code-review` here) and the review of its code owners.
- OpenCodeReview reviews the pull requests of the set together.

A pull request of honez whose branch name no other repository has is alone: it runs the tests above, and its own merge button merges it. A pull request from a fork is in no set.

Once the set merged, peppy `dev` builds with the commit that its lockfiles hold, as before the set: a pull request of peppy that takes the head of `main` into its lockfiles brings the merged change to it (see "The honez of Peppy").

## The honez of Peppy

The manifests of peppy name the branch `main` of this repository for each honez crate, and its two lockfiles (`Cargo.lock` and `peppy-shared/Cargo.lock`) hold one commit of it. Peppy builds its libraries and the honezd that it bundles from that commit. No manifest names a commit, and no manifest or lockfile of peppy names a branch of a set.

- **Take a newer commit:** run `cargo update -p honez` in the root of peppy and in `peppy-shared`, in a pull request of peppy. Both lockfiles then hold the head of `main`. To take another commit of `main`, add `--precise <commit>`.
- **What the CI of peppy refuses:** lockfiles that hold two commits of honez, a honez taken from another reference than the branch `main`, and a commit that `main` does not hold. A commit of a branch that is not merged is tested from the branch of a set, never from a lockfile.
- **The hubs:** the lockfile of each Rust node of a hub holds a commit of honez too, under the branch `main`. A dev build of peppy builds a node with the commit of the lockfile of that node, and a release build with the commit of its release (see below). A set that moves the commit of the lockfiles of peppy moves it in the nodes of the hubs too (`cargo update -p honez --precise <commit>` in each node), so that the hubs test their nodes with the honez of the next release, and the tests of that release build them before its tag is there.

### The tag of a Peppy release

A release of peppy `<version>` (for example `v0.43.0`) puts the tag `peppy-release/<version>` on the commit of honez that its lockfiles hold. The tag gives the honez of each released peppy:

- **Nodes:** `peppy node init` and `peppy node sync` of a release build of peppy give a Rust node manifests that name this tag in place of the branch, and name it in the `Cargo.lock` of a node that holds that commit. Cargo resolves the tag for a node with no lockfile, and for one whose lockfile holds another commit. A node of that peppy builds with the honez of its daemon, however far `main` went since.
- **The Peppy Platform:** `gh api repos/Peppy-bot/honez/commits/peppy-release/<version> --jq .sha` gives the commit of honez of a release of peppy.

Only the workflow `Parallel release` of peppy makes such a tag, when it publishes the release, with the same tag on each hub. It first checks that `main` holds the commit. A new run of a release whose tag is already on that commit keeps the tag, and a run whose lockfiles hold another commit stops. Two releases of peppy whose lockfiles hold the same commit put two tags on it.

Do not create, move or delete a tag `peppy-release/<version>` by hand, do not create a tag named `peppy-release`, and do not create a branch under `peppy-release/`. Three rulesets of the repository hold this: "peppy-release tags: only the release App creates them", "peppy-release tags never move" and "No peppy-release branches".

A release of peppy needs no release of honez: no version of the fork, no GitHub release and no image.

## Releases

A release is a tag `<version>-<n>` on a commit of `main`, for example `1.10.2-4`:

- `<version>` is the version of the workspace in `Cargo.toml`: the upstream release that the fork is on. The fork does not change it. It changes only when the fork takes a new upstream version.
- `<n>` counts the releases of the fork on that version, from 1.

The crates of a release keep the version `<version>`. Two releases of the same version differ by their tags.

The releases `1.10.2-1` to `1.10.2-3` have the names of upstream: their crates are `zenoh-<x>`, their binary is `zenohd`, and their image is `ghcr.io/peppy-bot/zenoh`.

A release does not move: the tag ruleset "Release tags do not move" of the repository blocks the update and the deletion of a tag `<version>-<n>`. Only the workflow makes a release tag; do not push one by hand.

## Make a release

Run the workflow `Publish Honez` by hand on `main`: in the Actions tab, or with `gh workflow run peppybot-honez.yml --ref main -R Peppy-bot/honez`. The run:

1. takes the next `<n>` (`peppy-image/next-release.sh`), and stops when the commit already is the newest release;
2. builds the image `ghcr.io/peppy-bot/honez` (`peppy-image/Dockerfile`: honezd and its REST plugin) for linux/amd64 and linux/arm64, and runs `peppy-image/smoke.sh` on each;
3. pushes the image with the tag `<version>-<n>`, then the git tag, and publishes the GitHub release.

The job summary and the release notes give the pin of the image. To finish a run that failed, re-run its failed jobs: they keep the number of the release.

### Image publication

Only the `ghcr` environment supplies the publishing account (`GHCR_PUBLISHER` variable) and its classic token (`GHCR_TOKEN` secret with `write:packages`). Restrict the environment to the `main` branch. Give that account write access to the public packages `honez` and `zenoh`. Keep package permissions independent of repository access and grant no workflow repository write access to those packages.

The dispatch input `version` defaults to `next`. Selecting a release tag builds both platforms at that tag and publishes just its image. The rebuild stops when the tag already exists. Check the source revision and digest in the job summary before updating pins.

## Use a release

- Cargo: name the tag for each honez crate, for example `honez = { git = "https://github.com/Peppy-bot/honez", tag = "1.10.2-4" }`, and write `use honez::...` in the code. The lockfile holds the commit of the tag. Peppy and its nodes take no release (see "The honez of Peppy").
- Image: pin the tag and the digest, `ghcr.io/peppy-bot/honez:1.10.2-4@sha256:<digest>`.

## Take upstream changes

The branch `upstream` holds the trees of upstream zenoh that the fork takes, each renamed by `honez-rename/rename_to_honez.py`. Each of its commits has two parents: the previous commit of the branch, and the upstream commit. `main` merges this branch, not upstream itself. The merge base is then a renamed tree, so both sides of the merge have the same rename, and git shows only the conflicts of real changes. Only `honez-rename/take_upstream.py` makes the commits of `upstream`.

1. Get upstream and the branch: `git remote add upstream https://github.com/eclipse-zenoh/zenoh.git` (once), then `git fetch upstream main` and `git fetch origin upstream:upstream`.
2. Add the renamed upstream to the branch: `honez-rename/take_upstream.py upstream/main`, then `git push origin upstream`.
3. On a branch from `main`, run `git merge upstream`, and resolve the conflicts of real changes. Keep the upstream workflows deleted: `.github/workflows` holds `peppybot-honez.yml`, `tests.yml` and `actions.lock` only. When the merge changes the tests of the upstream `ci.yml`, make the same change in `tests.yml`, and run `gh actions-lock` when it adds an action.
4. Open a pull request into `main`, and merge it with a merge commit. A squash or a rebase removes the branch `upstream` from the history of `main`, and the next merge of upstream then has the conflicts of the rename again.

When the merge changes the version of the workspace, the next release is `<version>-1` of the new version.
