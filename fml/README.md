# FML build of Bifrost

`fml-inc/bifrost` is a fork of [`maximhq/bifrost`](https://github.com/maximhq/bifrost).
This branch, `fml/release`, is what FML's subscription gateway runs. It is an
upstream release tag plus the few patches FML needs that upstream has not
merged yet.

## Branches

| Branch        | Contents                                                                                     |
| ------------- | -------------------------------------------------------------------------------------------- |
| `fml/release` | The default branch: an upstream release tag plus the patches below, and this `fml/` folder. |
| `main`, `dev` | Untouched mirrors of upstream. Never commit to them.                                         |

`fml/release` is the default branch so that the organization's branch
protection, which follows the default branch, covers the code the gateway runs
and leaves the mirrors free to be synced.

Upstream pull requests are opened from a personal fork, not from here, so this
repository carries nothing that is not either upstream or listed below.

## Changing `fml/release`

Every change lands through a pull request in this repository. The branch cannot
be pushed to directly, force-pushed or deleted; a pull request needs one
approval and is squash-merged.

`gh` treats a fork's parent as the default target, so name this repository
explicitly or the pull request opens against `maximhq/bifrost`:

```bash
gh pr create --repo fml-inc/bifrost --base fml/release
```

A change to the gateway's behavior is not live until an image is built from the
merged branch and the Terraform pin is moved to it (see Build).

## Patches carried

Based on upstream tag `transports/v2.9.0`.

| Upstream PR                                                  | What it adds                                                                  | Why FML needs it                                               |
| ------------------------------------------------------------ | ----------------------------------------------------------------------------- | -------------------------------------------------------------- |
| [#10492](https://github.com/maximhq/bifrost/pull/10492)      | `provider_response_id` on log rows                                            | The key that joins a gateway log row to a harness transcript  |
| [#10491](https://github.com/maximhq/bifrost/pull/10491)      | `agent_correlation_id` falls back to Claude Code's `x-claude-code-agent-id` | Separates a subagent's requests from its parent session's     |

There is also one change that exists only here, with no upstream pull request:

| Change                        | What it adds                                                                                                                                                                                         | Why FML needs it                                                                                                             |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| FML request-metadata feed     | `GET /api/fml/request-metadata?after=<seq>&limit=<n>`, and a `fml_export_seq` column on `logs` that the log store assigns, in application code, on every insert and update (`framework/logstore/fmlexport.go`) | FML copies request metadata out of the gateway. The dashboard's `/api/logs` returns message content and can only be paged by start time, which skips a request that finishes late. |
| Converted tools copy dropped  | The logging plugin no longer stores a second, chat-shape copy of each request's tool definitions in the `tools` log column (`textRequestParams` in `plugins/logging/utils.go`, upstream's `textRequestParamsAndTools`; the plumbing that carried the copy to the row is removed too). The tools stay in `params`, which is what the dashboard reads. The `tools` field stays in the log API schema, marked deprecated and empty for new logs. Open upstream as [#11042](https://github.com/maximhq/bifrost/pull/11042) (issue [#11041](https://github.com/maximhq/bifrost/issues/11041)); this follows that pull request's current revision. | For agent traffic the copy was about a quarter of every stored request (31 KB of 136 KB for a short Claude Code request). |
| Feed served with object storage | `HybridLogStore` (the store in use when `logs_store.object_storage` is set) serves the request-metadata feed from its database (`framework/logstore/hybrid_fmlfeed.go`). Without it the transport finds no feed on the store and registers no route, so the feed returns 404 as soon as object storage is turned on. With object storage a request is listed more than once: marking a row as offloaded is a row update, which draws a new sequence number, so it appears at insert, at completion and after each upload. Readers must upsert by request id (FML's copy does). |
| Request identity in objects   | With `object_storage` on, each request's object also carries `id`, `object_type`, `session_id`, `agent_correlation_id`, `provider_response_id`, `provider_request_id`, `parent_request_id`, `user_agent`, `served_model`, `stop_reason`, `stream` and `number_of_retries` (`putFMLIdentity` in `framework/logstore/payload.go`). The row still owns them; reading an object back does not take them from it. | FML imports requests from the bucket. Upstream keeps these fields in the DB row only, so an object on its own could not be attached to a session. |
| Provider request id          | A `provider_request_id` column on `logs`, filled by the logging plugin from the provider's response headers (`request-id`, else `x-request-id`, else the `x-oai-request-id` chatgpt.com sends; `providerRequestID` in `plugins/logging/writer.go`), and carried into the exported object. It is not in the request-metadata feed. A turn on the Codex WebSocket relay records none: the only headers there are the connection's. | Claude Code writes this value as `requestId` on every assistant line of its transcript. Upstream forwards the header to the client but does not store it. |
| Wildcard model list without keys | A virtual key whose `allowed_models` is `["*"]` admits any model on a configured provider that has no routable key, for a request already bound for that provider (`AdmitsAnyModelWithoutKeys` in `framework/modelcatalog/models.go`). Governance builds the rule once (`keylessAdmission`) and gives it to every access as an admission matcher (`WithAdmissionMatcher` in `framework/grant/access.go`), which is asked only after the ordinary model check refuses. It does not make the provider a candidate when a bare model name is routed: load balancing never asks the admission matcher, finds no candidate, and the catalog resolver pins the request to its route's own provider. A provider whose keys are all disabled counts as having none; one with an enabled key, including a key that blacklists every model, is unchanged. Open upstream as [#11125](https://github.com/maximhq/bifrost/pull/11125) (issue [#11118](https://github.com/maximhq/bifrost/issues/11118)); this follows that pull request's current revision, adapted to the v2.9.0 governance layout. | The gateway stores no provider keys, so upstream's catalog lists no models for its providers and a wildcard admitted nothing: every model had to be named on every key, and a model a subscription gained later was refused until it was added. Both providers sit on every key, so a wildcard that also made them routing candidates would send half of Claude Code's requests to `openai`. |

The feed returns an explicit allowlist of metadata columns and no message
content; a test asserts the exact set of fields on the wire. It pages by write
order, so a row written late or updated later is still delivered. A sequence
number is never issued twice: the highest number that may have been issued is
kept in its own one-row table, `fml_export_state`, because the log rows that
carry the numbers are deleted by retention and cleanup. A restart can therefore
leave a gap of up to 1024 numbers, which a reader paging by `after` does not
notice. The mark is committed durably whatever ordinary log writes use: with
`synchronous=FULL` on SQLite and with `synchronous_commit` on for its
transaction on Postgres, so a crash cannot roll it back.

The first start of a build that keeps this mark (`v2.8.0-fml.3`) records the
highest number on the rows that still exist. That is the only time the log rows
are read for it; every later start goes by the stored mark. On Postgres that
first start builds the `idx_logs_fml_export_seq` index before the read if it is
not there yet, so a large log table makes the first start slower, not fail.
Going back to a build that keeps no mark is not supported: it would number from
the rows again. It cannot know about rows that
were deleted earlier, so that one upgrade needs the reader's cursor, taken while
nothing can move it:

1. Stop the old gateway container. No new row can be written, and its cleanup
   cannot delete one.
2. Let the reader finish: wait for a copy to run and store nothing new, or
   pause it. A cursor read while the old gateway is still serving can be
   passed a moment later, and the floor would then be too low.
3. Read the reader's stored cursor. If more than one reader is being kept, take
   the highest.
4. Start the new image with `BIFROST_FML_EXPORT_SEQ_FLOOR=<that cursor>`.

The sequence then starts above everything the reader has passed. The log store
records the floor when it opens, before any request is logged, so one start
with it set is enough even if that process exits without logging anything. The
variable does nothing once the mark is past it. The gateway does not start with
a value that is not a non-negative integer, or with the variable set to nothing
(a cursor that expanded to an empty string); the error names the variable. To
run without a floor, leave the variable out entirely. If
the sequence ever reaches the top of its range, log writes fail with an error
instead of wrapping.

It assumes a
single gateway process writes the log store, and rows written before the column
existed are not part of it. ClickHouse log stores are not supported.

Each patch is the pull request's diff applied to the release tag. The
changelog and harness hunks (`tests/e2e/api/collections` and the generators
under `tests/e2e/api/runners`) are left out: they conflict on every upstream
merge and do not affect the build. When an upstream pull request changes in
review, bring the patch here up to its new revision.

Drop a patch from this table, and from the branch, once upstream releases it.

One upstream test is edited: `TestObjectMirrorCopyHoldsEveryStoredColumn`
(`framework/logstore/mirror_test.go`) requires every `logs` column to be copied
to an `object_storage_routes` bucket or listed as storage-local, and
`fml_export_seq` is listed there. Expect that hunk to conflict when upstream
changes the list.

## Build

```bash
gcloud builds submit --project fml-app-prod --config fml/cloudbuild.yaml .
```

This pushes `us-central1-docker.pkg.dev/fml-app-prod/fml/bifrost:v<version>`.
The version is `<upstream release>-fml.<revision>`; bump the revision in
`fml/cloudbuild.yaml` for every rebuild, and never push over an existing tag.
The gateway's Terraform (`infra/gcp/terraform/subscription-gateway` in
`fml-inc/fml`) pins the image by that tag and its digest.

The build uses `transports/Dockerfile.local`, not the release Dockerfile. See
the comment in `fml/cloudbuild.yaml` for why that matters.

### ARM64 image for external deployments

Use a clean checkout of the merged `fml/release` branch on an ARM64 Docker
builder. The script uses the same version and local Go modules as Cloud Build.
It loads the image into Docker's local image store and checks its architecture.
The image includes `LICENSE` and `THIRD_PARTY_NOTICES.md` under `/licenses/`.
The Google Artifact Registry image and the subscription gateway stay unchanged.

```bash
/bin/bash fml/build-arm64.sh
```

After testing, sign in to GHCR with package write access and push the exact
image name printed by the script. Use a fresh version for each release and
never replace a published tag.

```bash
version=$(sed -n 's/^  _VERSION: //p' fml/cloudbuild.yaml)
docker push "ghcr.io/fml-inc/bifrost:v$version"
```

On first publication, a package admin must make the `bifrost` package public
for anonymous pulls. Verify from a signed-out Docker client before announcing
the release.

```bash
docker pull --platform linux/arm64 "ghcr.io/fml-inc/bifrost:v$version"
```

## Keep the mirrors in sync

```bash
gh repo sync fml-inc/bifrost --branch main
gh repo sync fml-inc/bifrost --branch dev
```

The mirrors are not protected, which is what lets this fast-forward them. The
sync is manual: nothing in the fork runs it on a schedule. GitHub Actions are
turned off for the fork (repository settings, Actions, "Disable actions"), so
upstream's own workflows do not run here: they expect upstream's runners and
either fail to start or stay queued. The `fml/release` ruleset requires no
status checks. Confirm the current setting with
`gh api repos/fml-inc/bifrost/actions/permissions`.

## Move to a new upstream release

`fml/release` cannot be rebased onto the new tag, because it cannot be
force-pushed, and a pull request into it is squashed. So the new state is built
on the side and then proposed as one commit that replaces the branch's contents.

The commands assume a plain clone of `fml-inc/bifrost`, where the fork is the
remote `origin`.

1. Sync the mirrors, then fetch the release branch from the fork and the new
   tag from upstream. The mirror sync moves branches only, so the fork may not
   have the tag:

   ```bash
   git fetch origin
   git fetch https://github.com/maximhq/bifrost.git \
     refs/tags/transports/v<release>:refs/tags/transports/v<release>
   git rev-parse --verify transports/v<release>^{commit}
   ```
2. Build the new state on a scratch branch cut from that tag: re-apply each
   remaining upstream patch (`gh pr diff <number> --repo maximhq/bifrost | git
   apply --3way`, excluding the changelog and harness files), then bring over
   the FML-only changes and this `fml/` folder from `origin/fml/release`. Keep
   the `!THIRD_PARTY_NOTICES.md` exception in `.dockerignore` for the ARM64
   build. On the same branch, set `_VERSION` in `fml/cloudbuild.yaml` to the new
   `<upstream release>-fml.1`, and update the base tag and the tables in this
   file. Everything the release needs is then in the tree that gets reviewed.
3. Run the Go tests for the packages the patches touch, with a Go workspace
   over `core`, `framework`, `transports` and every plugin so local sources are
   used.
4. Commit everything on the scratch branch. `git apply --3way` only stages its
   changes, and the next step copies from the branch's last commit, not from
   the working tree: uncommitted patches would be left behind and the copy
   would be the bare upstream tag.

   ```bash
   git add -A
   git commit -m "Scratch: transports/v<release> with FML patches"
   git status --short   # must print nothing
   ```
5. Cut a branch from `origin/fml/release`, make its contents identical to the
   scratch commit, and open a pull request with it:

   ```bash
   git switch -c fml/upgrade-<release> origin/fml/release
   git restore --source=<scratch branch> --staged --worktree .
   git diff --quiet <scratch branch> && echo "matches the scratch branch"
   git commit -m "Move to upstream transports/v<release>"
   ```

   The diff is everything upstream changed between the two releases, plus any
   change to the patches, the version bump, and this file.
6. After the pull request is merged, build from a clean checkout of the merged
   `fml/release` commit, with no local edits: the build pushes the tag named by
   the committed `_VERSION`. Resolve the new image's digest once, and verify
   that digest against a keyless gateway before setting the Terraform pin to
   the same digest: a subscription request through Claude
   Code and through Codex, a log row with `provider_response_id` set, and a
   page from the request-metadata feed.

Because the merge is a squash, `fml/release` does not have the new tag as an
ancestor afterwards. Do not try to `git merge` an upstream tag into it; always
build from the tag as above.
