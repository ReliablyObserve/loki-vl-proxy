---
sidebar_label: Release Info
description: Release cadence, versioning policy, and how to follow loki-vl-proxy releases.
---

# Release Info

## Auto Release Precedence

`Auto Release` on `main` uses this precedence order:

1. explicit chart version override: if `charts/loki-vl-proxy/Chart.yaml` `version` is ahead of the latest git tag, release exactly that chart version
2. explicit release labels on merged PR: `release:major`, `release:minor`, `release:patch`, `no-release`
3. semantic PR labels: `breaking-change`, `feature`, `bugfix`, `performance`
4. conventional commit subjects (`feat`, `fix`, `perf`, `refactor`, `revert`, breaking markers)
5. fallback patch bump for non-doc/non-ci changes when no explicit signal is present

A breaking change (the `breaking-change` label, a `!:` subject or a `BREAKING CHANGE` footer) moves the minor version to the next multiple of ten and resets the patch: `2.62.3` becomes `2.70.0`, and `2.70.1` becomes `2.80.0`. Only an explicit `release:major` label bumps the major version.

## Skip Rules

Release is skipped when the change-set since the latest tag is docs/metadata/CI only:

- `README*`
- `CHANGELOG*`
- `docs/**`
- `.github/**`

Helm chart changes are treated as releasable. Metadata-sync commits are loop-protected with `[skip ci]`.

## Release Metadata Pull Request

After a release, the bot opens `release/metadata-v<version>`: it files the entries the tag shipped under `## [<version>]` and bumps the chart version and the README badges. The branch is generated against the main it was made from, and the `refresh-metadata-pr` job of `Auto Release` brings it up to date after the release job of each later run. When main needs other metadata files than the branch holds, or merging main into the branch would conflict or change them, the job regenerates the branch from main. When the files are right and the branch is only behind (branch protection merges an up to date branch only), it merges main into the branch with GitHub's update-branch, keeping the existing commits; the merge commit is signed by GitHub and the required checks run again. A branch that is already up to date is not touched. A refused update fails the job with an error that names the pull request and GitHub's answer; use the pull request's Update branch button (a token without the workflow scope may be refused across workflow-file changes, and that repeats on every run).

The `release-metadata-merge` commit status (`release-metadata-merge.yaml`, `scripts/ci/check_release_metadata_merge.py`) holds the merge itself. It reads the CHANGELOG that merging the pull request into the current main would produce (`git merge-tree`, the merge GitHub squashes) and fails when a release section lists an entry that release's tag does not contain, or when the merge conflicts. GitHub does not re-run pull request checks when main moves, so the workflow also runs on every push to main: it sets the open metadata pull requests to pending at once and then checks them against the new main. A red status names the entries. Wait for the refresh job to regenerate the branch; its new head is checked again. If a stale branch was merged anyway, move the entries back to `[Unreleased]` with a CHANGELOG-only pull request.

The `changelog-merge` commit status (`changelog-merge.yaml`, `scripts/ci/check_changelog_merge.py`) applies the same rule to every open pull request, and judges release metadata pull requests by the rule above, so one context covers all of them. A pull request that changes `CHANGELOG.md` fails when the CHANGELOG of its merge with the current main files an entry under a version whose tag does not contain it, when `CHANGELOG.md` conflicts in that merge, or when main has filed a release section since the branch was cut (the branch is stale across a release: git moves its `[Unreleased]` entries into the version cut while it was open, without a conflict, in the squash merge, an "Update branch" merge or a rebase). It runs on the pull request (`pull_request_target`, main's definition and checkout; the pull request head is fetched as git objects and only read by `git merge-base`, `diff`, `merge-tree` and `show`, so fork pull requests are checked too) and on every push to main, which sets every open pull request to pending at once and then checks it against the new main. Update the branch and check that the entries are still under `[Unreleased]`; the new head is checked again.

## GHCR Chart Visibility

Release workflows attempt to enforce public visibility for the OCI Helm chart package:

- package: `ghcr.io/reliablyobserve/charts/loki-vl-proxy`
- workflow secret: `GHCR_PACKAGE_ADMIN_TOKEN`

If `GHCR_PACKAGE_ADMIN_TOKEN` is not configured, release continues but visibility cannot be auto-enforced.

## GHCR Chart Push

`Auto Release` pushes the chart with `scripts/ci/push_release_chart.sh`. GHCR can answer 404 for a chart manifest it has just accepted, and `helm push` then fails with `failed to perform "Tag" on destination: sha256:<digest>: not found` before the version tag exists. The script retries the push (5 attempts, waits of 10, 20, 30 and 40 seconds), then pulls the tag back and requires the pushed digest and the same archive bytes. Every attempt pushes the same manifest, so a retry after such a partial push only adds the tag. Re-running a failed release job packages the chart again (same archive bytes, a new creation time), and the version tag moves to the new manifest; a failure at this step leaves no signature or release that names the earlier one.

## Release Validation

The release validation runs the whole test suite once, split over parallel `release-tests` jobs: `rest` runs every package except `internal/proxy` and `internal/querycorpus`, and shards 1 to 6 each run a share of those two packages' top-level tests. Every job runs `scripts/ci/go_test_unit.sh`, the CI test-shard runner, without `-race`, with `-count=1` and a 30 minute package timeout, with no Go cache. The jobs check out `main`, then add the release commit as a tree of its own (`git worktree add`). They do that only after `git merge-base --is-ancestor` shows the commit is in main's history, and they check that the tree's HEAD is that commit. The shards test that tree (`UNIT_ROOT`). `validate-release` reads its coverage, Go lines and chart from it and runs none of its code. So the commit `prepare-release` computed the version from is the one validated. A failing test fails its job and is named in its log, and no release follows. `validate-release` then merges the shards with `scripts/ci/merge_unit_shards.py --require-complete`, which fails unless every test ran in exactly one shard. The merged results give the test count (passed tests, subtests included) and the coverage of the merged profile for the metadata pull request, then the chart is linted. Before this, one `go test ./...` ran in a single job, and `internal/proxy` alone passed the 30 minute timeout (run 52506957325).