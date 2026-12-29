# honez, the Peppy fork of zenoh

Peppy-bot/honez is a fork of [eclipse-zenoh/zenoh](https://github.com/eclipse-zenoh/zenoh). Peppy and its nodes take honez from the commit of `main` that the lockfiles of peppy hold.

`main` is upstream zenoh with the names of honez, and the changes of the fork. A commit of `main` has no effect on a user until the lockfiles of peppy hold it.

## Names

honez has its own names for its software, and keeps the names of the Zenoh protocol:

- Each crate `zenoh-<x>` of upstream is `honez-<x>`, the crate `zenoh` is `honez`, and the binary `zenohd` is `honezd`. Each crate has a directory of the same name. A plugin library is `libhonez_plugin_<name>`, and a storage backend library is `libhonez_backend_<name>`: honezd and the storage manager search for these names.
- The module `zenoh` of the protocol crates (the Zenoh messages) is `honez`, because a Rust path to it has the same text as a path to the crate.
- The protocol keeps its names: the types (`ZenohId`), the environment variables (`ZENOH_HOME`, `ZENOH_RUNTIME`), the keys of the configuration, the encodings (`zenoh/bytes`), the key expressions, the QUIC protocol names and the wire protocol. honez talks with the routers and the clients of upstream zenoh.

The script `honez-rename/rename_to_honez.py` makes this rename on a tree of upstream zenoh. It does not change `PEPPY.md` and `honez-rename/`.

## Encryption of the links

The TLS and QUIC links of honez use the crypto provider `aws-lc-rs` of rustls, which has a post-quantum key exchange. Upstream zenoh uses the provider `ring`, which has none, and which rustls deprecates. No crate of the workspace enables the feature `ring` of rustls, so a use of `rustls::crypto::ring` that a merge of upstream adds does not compile: change it to `rustls::crypto::aws_lc_rs`.

The link probe of peppy (`probe_tls_reachable`) tells whether a router can link over TLS, so it has to name the provider of the honez that the lockfiles of peppy hold. Two providers accept different certificates: only `aws-lc-rs` has the curve P-521.

## Tests

Each pull request and each commit of `main` runs the workflow `Tests` (`.github/workflows/tests.yml`):

- the tests of zenoh that the upstream workflow CI runs, on Linux, macOS and Windows;
- the memory leak check `ci/valgrind-check`;
- the job `rename`: the tests of `honez-rename/`, and `honez-rename/rename_to_honez.py --check`, which fails when the tree has a zenoh name to rename.

Its first job, `scope`, runs `.github/scripts/scope.py`, which decides whether the change reaches the code that the tests build. A pull request that changes metadata alone (the code owners, the other workflows, the templates, the review, agent and editor settings, and outside every crate the documentation, the licence and `.gitignore`) skips the tests of zenoh and the memory leak check. The jobs `rename` and `lockfile` run on each pull request.

Its job `all` passes when each other job succeeded, or was skipped after `scope` decided that the change reaches no code. The ruleset "Pull requests into main pass the tests" of the repository requires the check `all` for a merge into `main`.

## Change honez and Peppy together

A change of honez that needs a change of its callers in Peppy lands as a pull request set: give the branch of honez and the branch of peppy the same name, and the branch of each hub that changes with them. The rules of a set are in `AGENTS.md` of `peppy-superproject`.

- The CI of the peppy pull request builds peppy, and the honezd that it bundles, with the head of the honez branch, in place of the commit that the lockfiles of peppy hold. The hubs of the set run that build.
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

## No release of the fork

honez has no release of its own: a commit of `main` reaches the daemons and the nodes of Peppy with a release of peppy. No workflow of this repository makes a version, a tag or a GitHub release, builds an image, or logs in to a registry. The Peppy Platform tests the image of its routers in its own CI: honezd starts and its REST plugin answers.

The tags `1.10.2-1` to `1.10.2-5` are releases `<version>-<n>` of the fork, where `<version>` is the version of the workspace in `Cargo.toml` and `<n>` counts the releases of the fork on that version. Each has a GitHub release:

- `1.10.2-1` to `1.10.2-3` have the names of upstream: their crates are `zenoh-<x>` and their binary is `zenohd`.
- `1.10.2-4` and `1.10.2-5` have the names of honez.

The router image `ghcr.io/peppy-bot/honez:1.10.2-5`, for linux/amd64 and linux/arm64, is a build of the tag `1.10.2-5` from `peppy-image/Dockerfile` of its commit. The inventory `docs/container-images.csv` of `peppy-superproject` gives its source commit and its digest.

These tags, their GitHub releases and this image stay, so that a build that names one keeps its source. The tag ruleset "Release tags do not move" of the repository blocks the update and the deletion of a tag `<version>-<n>`. Do not push a new tag of this form.

## Take upstream changes

The branch `upstream` holds the trees of upstream zenoh that the fork takes, each renamed by `honez-rename/rename_to_honez.py`. Each of its commits has two parents: the previous commit of the branch, and the upstream commit. `main` merges this branch, not upstream itself. The merge base is then a renamed tree, so both sides of the merge have the same rename, and git shows only the conflicts of real changes. Only `honez-rename/take_upstream.py` makes the commits of `upstream`.

1. Get upstream and the branch: `git remote add upstream https://github.com/eclipse-zenoh/zenoh.git` (once), then `git fetch upstream main` and `git fetch origin upstream:upstream`.
2. Add the renamed upstream to the branch: `honez-rename/take_upstream.py upstream/main`, then `git push origin upstream`.
3. On a branch from `main`, run `git merge upstream`, and resolve the conflicts of real changes. Keep the upstream workflows deleted: `.github/workflows` holds `open-code-review.yml`, `tests.yml` and `actions.lock` only. When the merge changes the tests of the upstream `ci.yml`, make the same change in `tests.yml`, and run `gh actions-lock` when it adds an action.
4. Open a pull request into `main`, and merge it with a merge commit. A squash or a rebase removes the branch `upstream` from the history of `main`, and the next merge of upstream then has the conflicts of the rename again.
