# Release pipeline

Releases are published from a merged, version-only pull request. The **Release**
workflow on `main` handles signing, verification, tag publication, and GitHub
release creation. It never pushes to `main`: the signed release commit is published
through its tags.
The **Release dry run** workflow is independent and prepares an unsigned manifest
preview without release credentials or deployment approval. Release Make entrypoints
reject local use and reject the dry-run workflow. Verification commands and
disposable test fixtures remain usable without publication access.

## Releasing

1. Optionally start a rehearsal from the Actions UI, or dispatch:

   ```sh
   gh workflow run release-dry-run.yml --ref main -f release-version=v1.2.0
   ```

2. Make sure the modules on `main` are tidy. The release PR cannot carry dependency
   changes, so its validation fails otherwise:

   ```sh
   make check-go-mod
   ```

   If it reports a difference, merge the result of `make update-go-mod` through an
   ordinary pull request first. Dependency update PRs can leave stale checksums.
3. From a clean checkout of current `main`, generate the version change and push it
   to a `release/VERSION` branch of this repository (not a fork):

   ```sh
   git switch -c release/1.2.0 origin/main
   python3 scripts/release/release_pr.py prepare --version 1.2.0
   git commit -am 'Release 1.2.0'
   git push origin release/1.2.0
   ```

   This writes the version to `scripts/release/version` and requires that version of
   the `shared` module in `sdkv1/go.mod` and `sdkv2/go.mod`. Branch and
   file omit the leading `v` that the tags and `go.mod` files have. The version must
   be above the last released one.
4. Open the pull request against `main`. Keep exactly one commit. **Release PR**
   (`release-pr.yml`) recomputes the change from the base revision and rejects any
   other difference. On that exact commit, without release credentials, it checks
   the live approval configuration, unused tags and GitHub release, and tidy modules,
   then runs the release-tool tests, build, lint, unit and integration tests.
5. After approval and a successful **Release PR validation** job, use **Squash and
   merge**. `main` requires signed commits, which GitHub's rebase merge does not
   create. If `main` advanced, update the branch and let validation run again first.
6. The merge starts **Release**. Its `handoff` job checks the PR, the exact merged
   source, and the successful validation of that PR head. The `release` job waits for
   approval of environment `release`, then repeats those checks on a fresh runner,
   signs, and publishes.

`main` keeps the last released version, so there is no development version to reopen
and `release_pr.py prepare-next` is refused. `main` may advance during publication
without affecting the release.

If a merged release never started publishing, dispatch **Release** from `main` with
the PR number: `gh workflow run release.yml --ref main -f pr=123`.

The published modules keep `replace github.com/scylladb/alternator-client-golang/shared
=> ../shared`. Go applies `replace` only in the main module, so consumers ignore it
and resolve the required `shared` version from its tag. Without it, neither the pull
request nor `main` could build or tidy before that tag exists.

## Dry run

The dry run accepts an optional `release-version` input. Leave it empty to
automatically increment the patch component of the highest stable root version
tag fetched from the repository: `v1.0.6` becomes `v1.0.7`.
Explicit versions use the existing Go version validation and do not require a
stable root tag. Automatic selection compares versions numerically and ignores
module-prefixed, prerelease, and build-metadata tags. A missing stable root tag or
an unsupported major version blocks automatic selection. The same version
is used for all four release tags. A dry run does not reserve a version.

Dry runs use only the default read-only checkout token. They do not select the
`release` environment, reference signing secrets, supply a publishing token, or
invoke the protected release job. They check the source and remote refs, run
the tests, tidy dependencies, and edit the release manifests. The summary reports
an unsigned preview; no commits, tags, pushes, or GitHub release are created.
Signing-key access and signature verification belong to the actual release. The dry
run and the `release` job share the repository release concurrency group.

The sole maintainer, `dkropachev`, approves deployments
and may approve their own runs. The operator may differ from the publisher signing identity,
including on reruns. No local keys, signed release commits, or tags are required from
operators. The workflow accepts new versions from `main`; historical retagging is
unsupported.

## Environment and credentials

The repository's `release` deployment environment lists only `dkropachev` as a
required reviewer and allows self-review. The required-reviewer and prevent-self-review
checks are commented out until other people start working on the repository;
restore the `drivers` team (ID `8797733`) and prevent self-review at that point.
The environment disables administrator bypass and permits only the `main` branch.
`pipeline.py` checks these remaining settings on the release pull request,
again before preparation, and again before publication. Validation has Actions read
permission to inspect the remote configuration. It reports every mismatched setting
and fails closed when the environment or branch policies cannot be read.
Check the live configuration independently, without a version or signing secrets:

```sh
python3 scripts/release/pipeline.py check-environment
```

This uses the current `gh` authentication and reads the configuration of
`scylladb/alternator-client-golang`; it does not change any settings.
Repository access and environment approval authorize
operators. Actor names do not select the signing key. Workflow context checks
route Make calls through these workflows; environment variables alone cannot prove
that GitHub granted deployment approval.

`GPG_PRIVATE_KEY` and `GPG_PASSPHRASE` are environment secrets. Only the preparation
step receives them, under `RELEASE_GPG_PRIVATE_KEY` and
`RELEASE_GPG_PASSPHRASE`. Keep the certification primary secret and revocation
material offline. The public certificate in `publisher.asc` is committed and
registered on `scylladb-publisher`:

* Certification fingerprint: `EB3EDCF6A3E1251CA3D1ED08E65668BAC19451C6`
* Signing fingerprint: `39C66EA80DA6527A673997EEA8D0025961FCB232`
* Identity: `ScyllaDB Publisher (scylladb/alternator-client-golang) <publish.code@scylladb.com>`
* Expiration: `2028-10-19T15:45:32+00:00`

Repository-level signing-secret copies must be removed after this workflow lands
and completes its first approved signed release. Keeping copies during that
transition avoids breaking the previously installed release path. GitHub cannot
return existing secret values; provisioning requires the original secure export
and passphrase. Upload credentials through stdin, never shell arguments or logs.

## Preparation and publication

Release PR validation and dry runs run release-tool tests, build, lint, and run unit
and integration tests. These dependency executables never run on the protected
release runner.

The protected release job starts from the parent of the merged commit and recreates
the release change there. It uses a fresh GitHub-hosted runner and imports only the
merged release's identity, which it verifies again; it uses no validation outputs,
state, tool paths, or caches. Its Go setup disables caching and uses
`GOTOOLCHAIN=local`; dependency requirements beyond the installed Go version fail
instead of switching toolchains automatically. Runner images, pinned Actions,
release helpers, and installed tools remain trusted. Filtered `go mod tidy` and
`go mod edit` remain part of trusted manifest preparation.

Release PR validation checks environment protections, version syntax, and absence of
all four remote version tags and an existing GitHub release.
The protected release job repeats these checks before importing signing credentials
because configuration and remote state can change while approval is pending.
Signing-key and passphrase validation and signed history preparation require the
approved job's environment secrets. Verification of the newly prepared history
follows preparation in that job using only the public key.

The workflow passes the parent of the merged commit as `RELEASE_BASE_COMMIT` to every
step. Dependency tidying strips signing inputs
and session configuration; it must not change anything, because the pull request
contains no such change. Preparation updates the version file and module manifests,
then creates one signed release commit and four signed annotated tags
(`vX.Y.Z`, `shared/vX.Y.Z`, `sdkv1/vX.Y.Z`, `sdkv2/vX.Y.Z`).
The release commit records the GitHub Actions run ID in a
`Release-Run` trailer so reruns can identify their own published history.

A public-only step verifies every commit in `RELEASE_BASE_COMMIT..HEAD`, every tag
signature and signed name, and their common release-commit target. The release commit
must be the only commit after the baseline, and every tag must hold exactly the source
of the merged pull request. The checkout
must be clean. Publication rechecks the live environment and remote state, then
pushes all four tags atomically without force. GitHub release creation
runs explicitly in the same job, so it does not depend on a second workflow being
triggered by a token-authenticated push.

A pipeline dry run executes all normal tests and prepares the release manifests
without signing credentials. It verifies that HEAD and all local refs remain
unchanged and reports the manifest diff. It neither tests the production signing
key nor creates or verifies release signatures. `make -n` remains a command
preview used by tooling tests.

## Signing sessions and logs

`signing.py` owns isolated temporary keyrings, fresh-agent passphrase validation,
protected-subkey layout checks before and after first use, and runtime Git signing
settings. Both general and OpenPGP-specific GPG programs select its pipe wrapper.
Passphrases travel through anonymous pipes; raw key exports and passphrases are
never written to new temporary files or passed as command arguments. Ordinary
parsed commands use stdout only; Git raw verification also reads its stderr status.
GOODSIG's key ID and VALIDSIG's full signing and primary fingerprints must match.
Expired, revoked, bad, ambiguous, or missing signatures are rejected.

Public verification and dependency commands receive no signing credentials.
Build groups and agents stop before temporary keyrings are removed on success,
failure, or catchable cancellation. Startup and teardown record pending signals;
SIGTERM, SIGHUP, and SIGINT return status `128+signal` after cleanup. A secondary
agent-shutdown error does not replace a failed command's status. Uncatchable kills
and machine failure still require runner cleanup.
Command execution requires Linux: a child subreaper adopts and stops orphaned
descendants even when they create separate sessions, then reaps them before exit.

`capture.py` holds command stdout and stderr in bounded memory and sanitizes
them completely before printing or writing logs. Redaction covers raw credentials,
armored key lines, base64, URL encoding, JSON escapes, and shell quoting. Raw output
is never spooled to disk. Overflow or cancellation discards incomplete output.
Git tracing is rejected. Validation uploads separate version-selection, target-check,
tool-test and project-test logs; release uploads version selection, target checks,
preparation, verification, publication, and summary logs. Both artifacts upload on failure. A log-write or incomplete-output
failure preserves an existing nonzero command status.

## Recovery and rotation

Use **Re-run failed jobs** after
a release failure. **Re-run all jobs** is supported too. Before a successful push,
the job prepares the release again.
After a successful push, it finds the signed release commit for
the same Actions run ID through its tags and verifies it
against the parent of the merged commit and all four remote tag objects, even if
`main` has advanced. The protected job then skips signing and pushing,
creates the missing GitHub release with notes since the previous stable tag, or preserves an existing matching release
and its notes/assets. The normal environment approval and policy checks still
apply. Log artifact names include the attempt number to avoid rerun collisions.

Conflicting history, tag objects, versions or release metadata fail visibly.
Dispatching a release PR whose tags already exist does not resume another run.
Runs dispatched before this update retain their original workflow and require
manual recovery. If automatic recovery fails, inspect the failed run's original
baseline, prepared commit ID, and remote tag object IDs.
Atomic pushing prevents publishing only some of the four tags. A failure after
that push can still leave published tags without a GitHub release. Never delete,
force-push, or replace published tags. Do not prepare the same version again when
any version tag already exists. The `v1.0.0`–`v1.0.6` tags are lightweight and
unsigned, so they fail the new signature verification gate. These existing tags
remain unchanged; historical retagging is unsupported.

If the tags were pushed but GitHub release creation failed, check out the
release commit recorded in the failed run's summary. Use the original full
baseline SHA and selected version from that summary with the publication helper:

```sh
RELEASE_BASE_COMMIT=ORIGINAL_FULL_BASELINE_SHA RELEASE_VERSION=v1.0.7 \
  python3 scripts/release/pipeline.py publish-release
```

This requires GitHub write access through `gh`. It verifies the signed prepared
history and all four remote tag objects before creating the missing GitHub release.
It creates no commits or tags and does not push refs. A matching existing release
keeps its notes and assets.

All accepted versions create ordinary GitHub releases (`prerelease: false`),
including suffix versions such as `v1.0.7-rc.1`. Publication preserves matching
ordinary releases and their notes/assets. A release manually marked as a GitHub
prerelease is conflicting metadata and requires investigation, even when its
version has a suffix. This policy applies throughout this PR, later review cycles
and resumed work; no follow-up status change or automatic metadata repair is
scheduled.

During rotation, pause releases, validate a new protected signing subkey, register
and distribute its public certificate, review both pinned fingerprints and the
certificate together, update the environment secret pair, and verify the next
approved signed release. Retain old public certificates for historical verification.
Use revocation when a key is compromised, rather than for routine rotation.

## Verification coverage

`make test-release-signing` exercises real Git, GnuPG, Make, local bare remotes,
disposable protected keys, full-history rejection, operator/rerun independence,
local-entrypoint rejection, isolated standalone artifact signing, cancellation,
secret redaction, and log-write failures. Most Go commands use controlled
substitutes; a separate disposable-module smoke test runs actual Go manifest
editing and builds. Workflow shell commands are exercised against a local remote
and a controlled GitHub API substitute. The **Run tests** workflow runs these
checks in its release-tooling job on pull requests and pushes to `main`.

These checks do not establish that live GitHub approval enforcement or the first
approved signed release succeeded. After merging, run the credential-free dry run
in Actions. For an actual release, observe the release PR validation and handoff
completing before the approval request. No real release is published by the test suite.
