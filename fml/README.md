# FML build of Bifrost

`fml-inc/bifrost` is a fork of [`maximhq/bifrost`](https://github.com/maximhq/bifrost).
This branch, `fml/release`, is what FML's subscription gateway runs. It is an
upstream release tag plus the few patches FML needs that upstream has not
merged yet.

## Branches

| Branch        | Contents                                                                 |
| ------------- | ------------------------------------------------------------------------ |
| `main`, `dev` | Untouched mirrors of upstream. Never commit to them.                     |
| `fml/release` | An upstream release tag plus the patches below, and this `fml/` folder. |

Upstream pull requests are opened from a personal fork, not from here, so this
repository carries nothing that is not either upstream or listed below.

## Patches carried

Based on upstream tag `transports/v2.8.0`.

| Upstream PR                                                  | What it adds                                                                  | Why FML needs it                                               |
| ------------------------------------------------------------ | ----------------------------------------------------------------------------- | -------------------------------------------------------------- |
| [#10492](https://github.com/maximhq/bifrost/pull/10492)      | `provider_response_id` on log rows                                            | The key that joins a gateway log row to a harness transcript  |
| [#10491](https://github.com/maximhq/bifrost/pull/10491)      | `agent_correlation_id` falls back to Claude Code's `x-claude-code-agent-id` | Separates a subagent's requests from its parent session's     |

There is also one change that exists only here, with no upstream pull request:

| Change                        | What it adds                                                                                                                                                                                         | Why FML needs it                                                                                                             |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| FML request-metadata feed     | `GET /api/fml/request-metadata?after=<seq>&limit=<n>`, and a `fml_export_seq` column on `logs` that the log store assigns, in application code, on every insert and update (`framework/logstore/fmlexport.go`) | FML copies request metadata out of the gateway. The dashboard's `/api/logs` returns message content and can only be paged by start time, which skips a request that finishes late. |

The feed returns an explicit allowlist of metadata columns and no message
content; a test asserts the exact set of fields on the wire. It pages by write
order, so a row written late or updated later is still delivered. A sequence
number is never issued twice: the highest number that may have been issued is
kept in its own one-row table, `fml_export_state`, because the log rows that
carry the numbers are deleted by retention and cleanup. A restart can therefore
leave a gap of up to 1024 numbers, which a reader paging by `after` does not
notice.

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
changelog and `tests/e2e/api/collections/provider-harness.json` hunks are left
out: they conflict on every upstream merge and do not affect the build.

Drop a patch from this table, and from the branch, once upstream releases it.

## Build

```bash
gcloud builds submit --project fml-app-prod --config fml/cloudbuild.yaml .
```

This pushes `us-central1-docker.pkg.dev/fml-app-prod/fml/bifrost:v<version>`.
The version is `<upstream release>-fml.<revision>`; bump the revision in
`fml/cloudbuild.yaml` for every rebuild, and never push over an existing tag.
The gateway's Terraform (`infra/gcp/terraform/subscription-gateway` in
`fml-inc/fml`) pins the image by that tag.

The build uses `transports/Dockerfile.local`, not the release Dockerfile. See
the comment in `fml/cloudbuild.yaml` for why that matters.

## Keep the mirrors in sync

```bash
gh repo sync fml-inc/bifrost --branch main
gh repo sync fml-inc/bifrost --branch dev
```

There is no scheduled job for this: GitHub Actions are left off in the fork so
that upstream's own workflows do not run here.

## Move to a new upstream release

1. Sync the mirrors and fetch the new `transports/v<release>` tag.
2. Create the new branch state from that tag and re-apply each remaining patch
   (`gh pr diff <number> --repo maximhq/bifrost | git apply --3way`, excluding
   the changelog and harness files).
3. Run the Go tests for the packages the patches touch, with a Go workspace
   over `core`, `framework`, `transports` and every plugin so local sources are
   used.
4. Bump `_VERSION`, build, and verify the image against a keyless gateway
   before changing the Terraform pin: a subscription request through Claude
   Code and through Codex, and a log row with `provider_response_id` set.
