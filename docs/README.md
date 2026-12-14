# Vite+ remote cache for Cloudflare

This repository is Vite+'s Cloudflare implementation of a remote cache server for `vp run`, designed in the [remote cache RFC](../rfcs/0001-remote-cache.md) ([PR #716](https://github.com/voidzero-dev/vite-task/pull/716)): a TypeScript Worker, primary D1 metadata, and a private R2 Standard bucket. It speaks protocol version 2, from the [shared cache RFC](https://github.com/voidzero-dev/vite-task/pull/1115). Anyone can read an enabled namespace. Only a signed GitHub Actions token for the registered public repository can publish: a `push` to a [protected branch](#protected-branches-and-merge-queues), a run of its merge queue, or a pull request once an operator opts the namespace in to [pull request uploads](#pull-request-uploads).

This package implements only the HTTP server and operator CLI (the `vp run` client ships in Vite+). Cache keys, values, and blobs remain opaque. A successful lookup does not prove that a result is reusable; a client must validate its inputs and output archive.

[![Deploy to Cloudflare](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https%3A%2F%2Fgithub.com%2Fvoidzero-dev%2Fvite-plus-remote-cache-cloudflare)

**Start here:** [Deploy the service and bind your repository](self-hosting.md#quick-start-deploy-to-cloudflare). The button creates a standalone repository and provisions storage. Set `CACHE_REPOSITORY` to your public GitHub repository and keep the default `free` profile. The guide covers build-token permissions, deployment checks, custom domains, and connecting `vp run`.

## Protocol

The endpoint is `https://<host>/projects/<namespace>`. Namespaces use 1–63 lowercase letters, digits, or hyphens, starting with a letter or digit. An operator can register up to 100 namespaces per deployment.

| Request                                                               | Success                                                                                       |
| --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `POST /fetch`, `application/cbor`, `{ key: bytes, accept: [string] }` | CBOR `{ kind: "exact", entries: [{ value: bytes, blob_id: string \| null, class: string }] }` |
| `GET /blob/{blob_id}`                                                 | Raw bytes with `application/octet-stream`                                                     |
| `POST /store`, `multipart/form-data`                                  | CBOR `{ blob_id: string \| null }`                                                            |

Every response carries `VP-Remote-Cache-Protocol: 2`, an error included. A client reads an answer without the header as a version 1 server's.

`/store` requires one `metadata` part with content type `application/cbor` and fields `{ key: bytes, value: bytes }`, plus an optional `blob_id: string`. An optional `blob` part has content type `application/octet-stream`. Either part order works. An omitted blob returns `null`; an empty blob gets an ID. Duplicate parts, unknown parts, duplicate envelope fields, invalid types, and truncated bodies are rejected.

The server skips request fields it doesn't know, nested up to 16 levels, so a later version can add fields. That covers a version 1 client's `secondary_key`: the field finds nothing, and a miss has no fallback answer.

Empty and non-UTF-8 keys work. CBOR definite and indefinite maps and byte strings work, including noncanonical lengths. The bounded envelope decoder never decodes `value` contents. Chunked strings have a 4,096-chunk bookkeeping limit.

### Partitions

Each entry lives in the partition its writer's token earns. The server derives the partition from the verified token; a store can't choose it.

| Writer                                                | Partition         |
| ----------------------------------------------------- | ----------------- |
| `push` to a protected branch                          | `protected`       |
| `merge_group` run of a protected branch's merge queue | `queue:<commit>`  |
| `pull_request` run                                    | `shared:<branch>` |

`<commit>` is the token's `sha`, the commit the queue builds. `<branch>` is the token's `head_ref`, the pull request's head branch.

A fetch answers from the partitions its `accept` field names: those partitions in the order the request names them, and newest first within one. Each entry states its partition in `class`. A request without `accept`, such as a version 1 client's, reads `protected` alone, so it never restores what a pull request stored. Names that aren't a partition's, such as `local`, are skipped, as are repeated names. A fetch reads at most 8 partitions. It returns at most 40 entries under the `free` profile and 128 under `paid`.

A key keeps several entries in each partition ([RFC 0003](../rfcs/0003-several-entries-per-key.md)). A store adds an entry for its key; concurrent stores to a key are all kept. When a key has more than its namespace's `entries_per_key` (8 by default, at most 16) in one partition, that partition's oldest entries of the key are retired. Stores from one pull request can't push out a protected branch's entries or another pull request's. The client uses the first entry that matches its inputs.

### Shared blobs

A store that names `blob_id` adds an entry that points at a blob the namespace already holds, in place of uploading the bytes again. A run uses this to store a result it restored from another partition, for example a push storing what its merge queue built. The response returns the same ID. The ID must name the blob of a live entry in the same namespace: otherwise the store returns `404`. A store with both `blob_id` and a `blob` part returns `400`.

The server keeps a blob for as long as an entry names it. When the blob's R2 object is less than 24 hours old, the new entry names the same object, and the byte budget charges the object once. An older object would reach the bucket's lifecycle rule before the new entry expires, so the Worker copies it and charges the copy. Cleanup deletes an object when the last entry that names it is gone.

HTTP status codes follow the [local RFC](../rfcs/0001-remote-cache.md#4-http-api-mapping). A fetch returns `404` when no partition it names holds a live entry for the key. An unavailable blob also returns `404`, including when its R2 object is missing, and so does a store whose `blob_id` names no live blob. These responses use plain text. A missing or unreadable value for any of a key's live entries is a storage failure and returns `503`, as specified in [the read design](../rfcs/0001-remote-cache.md#7-fetch-and-download-implementation).

Errors have `Content-Type: text/plain; charset=utf-8`. Codes are `400` for invalid input, `401` for invalid/missing/expired tokens, `403` for a signed token that fails write policy, `404` for absent data or unavailable namespaces/routes, `413` for size limits, `500` for an incomplete operation, and `503` for unavailable authorization/storage, failed publication guards, quotas, or concurrency admission after a wait for a slot. `503` includes `Retry-After: 60`. A `503` body names its cause in parentheses, such as `Service unavailable (concurrency_limit)`.

All responses disable caching. No CDN cache, R2 public URL, presigned URL, administrative HTTP route, or authentication redirect is exposed. The request host is never used as the JWT audience.

## Local checks

Use the Node.js version in `.node-version` and the repository's pinned pnpm version. The supported runtime range is Node.js `^22.18.0 || ^24.11.0 || >=26.0.0`. From the repository root:

```sh
pnpm install --frozen-lockfile
pnpm check
pnpm smoke
```

The repository created by the deployment button runs the same commands. `pnpm check` generates binding/runtime types, runs Vite+ formatting, lint, and type checks, and runs the existing TypeScript compiler check on all source, operator, benchmark, test, and Vite+ configuration files. `pnpm smoke` runs isolated workerd/D1/R2 tests with `vite-plus/test` and bundles a Wrangler deployment dry run. Tests generate a temporary RSA key and intercept only GitHub's fixed JWKS URL. They need no Cloudflare account, GitHub credentials, or client adapter. CI runs them on Linux.

Vite+ is pinned in `pnpm-workspace.yaml`; `vite.config.ts` configures formatting, linting, and tests. CI uses `voidzero-dev/setup-vp` to install the pinned Vite+ version and the Node.js version from `.node-version`, then runs scripts with `vp run`. With the global CLI, use `vp install --frozen-lockfile`, `vp run check`, and `vp run smoke`. The `packageManager` field selects pnpm for Vite+ dependency commands. A global installation is optional: use `pnpm exec vp <command>` for the local CLI.

`vp test run` runs the test suite once; `vp test` starts watch mode in an interactive terminal. `vp run <task>` runs a project script, so `vp run test` uses the one-shot test script and `vp run check` generates Worker types before checking. After generating types with `vp run types`, you can also run `vp check` directly. Use `vp run dev` for the Wrangler dev server and `vp run build` for the deployment dry run. The built-in `vp dev` and `vp build` run Vite and do not call these Wrangler scripts. This Worker keeps Wrangler's binding, scheduled-event, and deployment configuration.

`pnpm dev` starts Wrangler with local bindings. Apply the local schema with `pnpm exec wrangler d1 migrations apply INDEX --local`. No namespace is enabled in the template. Use `pnpm test` for a fully initialized, isolated smoke test; it exercises authorized writes without creating a development signing-key bypass in production.

## Setup

For your own service and application repository, use the [self-hosting guide](self-hosting.md). The commands below are the operator reference.

For continuous deployment and smoke tests against one persistent Cloudflare staging environment, follow the [deployment and e2e plan](e2e-plan.md). Internal PRs and main-branch pushes share the same Worker, D1 database, and R2 bucket. The plan includes GitHub configuration, the complete test matrix, and manual verification. Closing a PR leaves staging available. Maintainers deploy this repository's production cache manually; see [Production deployment](e2e-plan.md#production-deployment).

Use a dedicated Worker, D1 database, and bucket. The operator requires `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` in its environment. The token needs account permissions for Workers Scripts, D1, and Workers R2 Storage, plus route/zone permissions if using a custom domain. Enable R2 in the account first. Credentials stay in the operator process and Wrangler; they are never stored in namespace policy or passed as command arguments.

Run from this package directory:

```sh
pnpm operator setup --name my-public-cache --namespace docs --repo owner/repository --origin https://my-public-cache.account-subdomain.workers.dev
```

Use the account's actual Workers subdomain. For a custom domain, set `--origin https://cache.example.com`. Setup disables the unused `workers.dev` alias for a custom domain and disables preview URLs. It rejects an R2 bucket with public custom domains and disables its `r2.dev` access.

Setup discovers resources by name, creates missing resources, applies migrations, resolves public repository and owner IDs through GitHub, records the default branch and exact audience, installs lifecycle/Cron settings, deploys, and prints the endpoint. Repeated setup does not duplicate resources or re-enable a withdrawn namespace. An incompatible origin or repository is rejected before setup changes existing policies, bucket settings, or saved configuration. Configuration is written to the ignored `wrangler.operator.json`; keep a secure backup of this non-secret file.

Start with Workers Free. The operator defaults to the `free` resource profile: an 8 GB budget, 20,000 entry keys, 16 generations per Cron run, and 40 entries per fetch. Under protocol version 2 each input state of a task is a key, and so is each index list, so a namespace holds more keys than before: raise `--entry-limit` when stores fail with `503`. A paid subscription is optional. Setup does not purchase or change a Workers subscription, and R2 must be enabled separately.

Check deployed CPU and usage for your workload. Workers Free currently allows [10 ms of CPU per invocation](https://developers.cloudflare.com/workers/platform/limits/); maximum payloads are not yet validated against that allowance. Local CPU measurements are diagnostic, not Cloudflare billing measurements. Lower payload limits or select Workers Paid if your workload exceeds Free limits.

For a deployment on Workers Paid, explicitly select `--profile paid` when you need the larger cleanup batch of 256 generations per Cron run or fetches that return up to 128 entries. This option does not upgrade the account or increase storage or retention. Keep `free` on a Workers Free account: a fetch of more than 40 entries passes the 50 subrequests a request gets there. Select those independently with `--byte-limit` and `--retention-days`. Retention can be 1–365 days. For example:

```sh
pnpm operator setup --name my-public-cache --namespace docs --repo owner/repository --origin https://cache.example.com --profile paid --retention-days 30 --byte-limit 30000000000
```

Set GitHub Actions `id-token: write` only on the trusted publishing job. The token audience must equal the printed endpoint. No cache secret is needed in GitHub. A token with a customized `sub` can work because policy uses signed IDs, branch, visibility, and event claims. Tokens for fork repositories, tags, pushes to other branches, scheduled or manual runs, `pull_request_target`, or `workflow_run` are denied. A PR token stores under its pull request's partition, unless the namespace turned pull request uploads off.

### Pull request uploads

A namespace accepts uploads from `pull_request` runs of its repository. An operator turns them off with `pnpm operator policy --namespace docs --pull-requests off`, or passes `--pull-requests off` to the setup that creates the namespace. `--pull-requests on` turns them on again. The namespace accepts a `pull_request` token that passes the same audience, repository/owner ID, and visibility checks as a push and also has `ref` `refs/pull/<number>/merge`, `ref_type` `branch`, and a `head_ref`. The base branch doesn't matter, so a stacked pull request stores too. `pull_request_target`, `workflow_run`, tags, and workflows in fork repositories remain denied.

A pull request's entries go to `shared:<head branch>`. A build of a protected branch reads `protected` and its merge queue's partition, so it never restores what unreviewed code stored. The readers of a `shared` partition are the runs that name it: the pull request's later runs, the pull requests stacked on it, and developer machines on those branches. They trust that branch's code as much as the repository does.

Pull request entries count against the namespace's byte and entry limits. A namespace at its limit rejects every store that needs room, a protected branch's included: raise `--byte-limit` and `--entry-limit`, or turn pull request uploads off.

Fork PR workflows run in the base repository, so their tokens carry its repository and owner IDs; the server cannot tell them from same-repository PRs. The policy depends on GitHub not granting `id-token: write` to fork PR workflows. GitHub grants write permissions to them only when the repository enables **Send write tokens to workflows from pull requests**, a setting [GitHub offers for private repositories only](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository#enabling-workflows-for-forks-of-private-repositories). GitHub treats Dependabot PRs like fork PRs.

### Protected branches and merge queues

A push to the repository's default branch stores `protected` entries. `pnpm operator policy --namespace docs --protected-branches release/1.x,next` registers more branches, such as release branches, and replaces the earlier list. An empty value clears it. A namespace registers up to 16 branches besides the default one. The client must name the same branches in its config.

A `merge_group` run stores under `queue:` and the commit it builds. Its `ref` must be a queue branch of a protected branch (`refs/heads/gh-readonly-queue/<branch>/<name>`), and its `sha` must be a full commit ID. The queue's commit isn't on the branch yet, so its entries reach `protected` when the push to that commit stores them again, [sharing their blobs](#shared-blobs).

## Limits and authorization

| Resource                            | Default maximum    |
| ----------------------------------- | ------------------ |
| Each key                            | 16 KiB             |
| Opaque value                        | 4 MiB              |
| Store metadata                      | 5 MiB              |
| Fetch request                       | 40 KiB             |
| Blob                                | 64 MiB             |
| Entire store request                | 72 MiB             |
| Multipart headers per part          | 8 KiB              |
| Multipart parts                     | 2                  |
| R2 upload part                      | 5 MiB, sequential  |
| Store request deadline              | 2 minutes          |
| Metadata / blob lookup deadline     | 15 seconds         |
| Upload lease                        | 15 minutes         |
| Entries per key and partition       | 8, at most 16      |
| Partitions read by a fetch          | 8                  |
| Entries returned by a fetch         | 40 (`paid`: 128)   |
| Protected branches per namespace    | The default + 16   |
| Blob shared without a copy          | Up to 24 hours old |
| Retired-entry/late-upload grace     | 10 minutes         |
| Concurrent stores/reads per isolate | 2 / 32             |
| Wait for a store/read slot          | 30 / 10 seconds    |

The `LIMITS` Wrangler variable is a JSON object with optional keys `key`, `value`, `metadata`, `fetch`, `blob`, `store`, `headers`, and `deadlineMs`. It can lower the tested ceilings. Envelope limits must accommodate their field limits and framing. Raising ceilings requires code changes and new memory, CPU, and account-limit measurements. An HTTP request without `Content-Length` reserves the full store limit. Actual bytes replace that reservation only at publication; pending, retired, and deleting generations remain charged.

GitHub authorization uses `jose`, `RS256`, the fixed issuer `https://token.actions.githubusercontent.com`, and its fixed HTTPS JWKS endpoint. The server checks exact string types for audience, repository/owner IDs, visibility, `ref`, ref type, and event, plus `head_ref` for a pull request and `sha` for a merge queue run. It requires integer `exp`, `nbf`, and `iat`, permits 30 seconds of skew for not-before/issued-at checks, accepts at most a 15-minute token lifetime, and never publishes after expiry. Token headers cannot supply signing-key URLs or embedded keys.

Tokens are limited to 16 KiB. JWKS bodies are limited to 64 KiB, requests to five seconds, cached keys to ten minutes, and refresh attempts to one per 30 seconds per isolate, including failures. Requests that need keys while a refresh runs wait for it and share its result. Unknown key IDs cannot cause unlimited refreshes. Missing usable keys fail closed. A maintainer's policy change increments its version; publication checks that version, current scope/deployment state, token expiry, lease, bytes, and identity quotas inside the D1 transaction.

Requests aren't rate limited. Reads do not write D1 counters or refresh retention.

## Operations

```sh
pnpm operator status
pnpm operator bind --namespace another-project --repo owner/another-repository
pnpm operator bind --namespace docs --repo owner/repository
pnpm operator policy --namespace docs --writes off
pnpm operator policy --namespace docs --pull-requests off
pnpm operator policy --namespace docs --protected-branches release/1.x,next
pnpm operator policy --namespace docs --enabled off
pnpm operator policy --namespace docs --enabled on --writes on
pnpm operator policy --namespace docs --retention-days 30 --byte-limit 30000000000
pnpm operator policy --namespace docs --entries-per-key 16
pnpm operator deployment --byte-limit 30000000000
pnpm operator deployment --writes off
pnpm operator deployment --enabled off
pnpm operator upgrade
```

`bind` refreshes repository display data, owner ID, and default branch for an existing repository, or registers a new namespace. It never silently moves existing public data to a different repository. Per-scope and deployment byte/entry limits all apply; use `--byte-limit` and `--entry-limit` to change them explicitly. The entry limit counts keys, once for each partition that holds the key, not each key's entries. `--entries-per-key` sets how many entries a key keeps; a fetch reads up to that many values. Lowering a limit below current use blocks further publication until cleanup or an operator change restores capacity.

`status` reports policy, charged bytes, entry counts, generation states, cleanup eligibility, and actual D1 storage. It warns at 400 MB. Set provider alerts at 80% of request, CPU, R2 operation/storage, and D1 read/write/storage allowances. Monitor cleanup delay and pending bytes, and pause writes before a backlog reaches the storage ceiling. Public requests and other services in the same account can exhaust allowances even when this cache's byte budget is respected.

Sampled structured logs include request ID, namespace, operation, the protocol version the client stated, exact/miss/error outcome, HTTP status, request/response sizes, duration, D1 rows/query latency/storage, and R2 operation attempts. Verified writes add signed repository ID, workflow ref, run ID/attempt, commit SHA, event name, a pull request's head branch, and the partition the store went to. They exclude tokens, keys, values, blobs, and database errors. `LOG_SAMPLE_RATE` defaults to `0.1` and applies to failures too. Provider transfer metrics account for disconnected downloads; logged response size describes the selected response. A server exact hit is distinct from a client-validated cache hit.

### Cleanup and withdrawal

Every five minutes Cron claims a bounded indexed set of eligible generations, aborts known multipart uploads, deletes immutable object names, then releases charges. Failed deletion is retried after ten minutes. Conditional claims and generation-specific foreign keys preserve a key's newer entries. A blob object that another entry still names stays, and that entry takes over its charge.

Each entry expires seven days after its store by default. A retired entry's blob ID keeps its bytes for ten minutes. Abandoned uploads get a late-operation grace period after their lease ends. R2 lifecycle rules abort unfinished multipart uploads after one day and expire objects after retention plus two days (9/32 days for 7/30-day retention). A retention high-water mark prevents later policy reductions from deleting older generations early. Lifecycle covers the crash window between multipart creation and recording its ID; it supplements D1 accounting.

To withdraw and delete one namespace:

```sh
pnpm operator purge --namespace docs --confirm docs
```

To delete all deployment data and resources:

```sh
pnpm operator teardown --confirm my-public-cache
```

Teardown first disables access and writes and schedules deletion. If generations remain, it exits with a message to check `status` and repeat after Cron drains them. It keeps Cron and accounting available until R2 accepts deletion of the empty bucket, then deletes D1 and the Worker. Lifecycle may need to finish orphan cleanup before the bucket is empty. These commands require the operator's Cloudflare credentials; no HTTP caller can administer the service.

Public data can include logs, source maps, and input metadata. Only publish results intended for public distribution. Making a GitHub repository private does not withdraw existing cache data; disable/purge its namespace. Disabling writes or changing policy stops pending publication at the D1 guard. Job cancellation alone does not revoke an already issued bearer token, and downloaded public copies cannot be recalled.

### Upgrade and recovery

Keep the lockfile and compatibility date pinned. `upgrade` applies migrations before deploying the Worker. Migration `0004_partitions` moves a deployment to protocol version 2. It clears cache data and keeps policy rows, like `0003_entries_per_key` before it: entries stored earlier carry no record of their writer, so the server can't file them under a partition. The bucket's lifecycle rules delete the old objects. The migration also drops the association limits, so remove `--association-limit` from scripts that call the operator. It turns pull request uploads on in every namespace: after the upgrade, run `pnpm operator policy --namespace <namespace> --pull-requests off` for a namespace that should refuse them. Between the migration and the Worker deployment, a few seconds apart, the running Worker answers `503`, which clients treat as a miss. Back up `wrangler.operator.json` and the `scopes`/`deployment` policy rows separately from disposable cache data. `status` exports readable policy data. Before a migration that changes the schema contract, retain a compatible Worker bundle; do not roll back to code that predates a required schema change.

A D1 restore cannot restore deleted R2 objects. Missing live values return `503`; missing blobs return `404`. After partial recovery, create a new namespace and retire the old one, or reconcile the generation records and objects before enabling it. Do not restore stale policy over an intentional withdrawal.

## Measurements and release checks

Run `pnpm benchmark` for isolated workerd profiling of cold/warm JWKS stores, 250 KB and 4 MiB values, and 5/20/50 MB plus 64 MiB blobs at concurrency one and two. It writes ignored `benchmark-results.json`. The initial run is in [measurements/local.json](../measurements/local.json).

The benchmark records wall time, V8 CPU samples, and heap/backing-store observations. Codec encode/decode CPU is measured separately in Node. Sampling is diagnostic, excludes some native runtime work, and is not Cloudflare's CPU billing metric. Post-operation heap readings are not peak isolate memory. Maximum-sized concurrent requests also pass the local runtime's memory checks, but production CPU, memory, R2/D1 latency, and usage still require a limited trial before a Free-plan release claim. Use [Cloudflare's CPU profiling tools](https://developers.cloudflare.com/workers/observability/dev-tools/cpu-usage/) and deployed request metrics for that gate.

The tests cover protocol fixtures, every multipart split position, binary identity semantics, all write-policy claim classes, partition isolation and fetch order, shared and copied blobs, JWKS outages/cooldowns, no-blob/empty-blob behavior, atomic concurrent stores, failed publication guards, quota accounting, R2 failures, unknown-length cancellation, namespace withdrawal, and deletion retries. No platform is skipped. The Worker deployment template and operator commands are checked locally; actual resource provisioning requires an operator account.

Implementation references: [D1 transactions](https://developers.cloudflare.com/d1/worker-api/d1-database/), [R2 Worker API](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/), and [lifecycle rules](https://developers.cloudflare.com/r2/buckets/object-lifecycles/).
