# Vite+ remote cache for Cloudflare

<!-- README.md, docs/README.md and docs/self-hosting.md hold this same block. Delete it from all three when a released Vite+ speaks protocol version 2. -->

> [!WARNING]
> This server speaks protocol version 2, and as of December 2026 no released Vite+ does (the latest is 1.11.1). `vp run` gets `400` for each request, runs its tasks and stores nothing in this cache. Keep a deployment that is in use at commit [`2fc6309`](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/tree/2fc6309a496099d743a14c3d032d5511b1fa7da8), and don't run `pnpm operator upgrade` or `pnpm operator setup` for it from a newer checkout before a release speaks version 2.

This repository is Vite+'s experimental Cloudflare implementation of a remote cache server for `vp run`, designed in the [remote cache RFC](../rfcs/0001-remote-cache.md) ([PR #716](https://github.com/voidzero-dev/vite-task/pull/716)): a TypeScript Worker, primary D1 metadata, and a private R2 Standard bucket. It speaks protocol version 2 of the [shared cache RFC](https://github.com/voidzero-dev/vite-task/pull/1115), as [RFC 0004](../rfcs/0004-protocol-version-2.md) implements it. Anyone can read an enabled namespace. Only a signed GitHub Actions token for the registered public repository can publish: a `push` to one of its branches, or a pull request once an operator opts the namespace in to [pull request uploads](#pull-request-uploads).

This package implements only the HTTP server and operator CLI (the `vp run` client ships in Vite+). Cache keys, values, and blobs remain opaque. A successful lookup does not prove that a result is reusable; a client must validate its inputs and output archive.

[![Deploy to Cloudflare](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https%3A%2F%2Fgithub.com%2Fvoidzero-dev%2Fvite-plus-remote-cache-cloudflare)

**Start here:** [Deploy the service and bind your repository](self-hosting.md#quick-start-deploy-to-cloudflare). The button creates a standalone repository and provisions storage. Set `CACHE_REPOSITORY` to your public GitHub repository and keep the default `free` profile. The guide covers build-token permissions, deployment checks, custom domains, and connecting `vp run`.

## Protocol

The endpoint is `https://<host>/projects/<namespace>`. Namespaces use 1–63 lowercase letters, digits, or hyphens, starting with a letter or digit. An operator can register up to 100 namespaces per deployment.

| Request                                                          | Success                                                                                 |
| ---------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `POST /fetch`, `application/cbor`, `{ keys: [bytes] }`           | CBOR `{ results: [{ key: bytes, entries: [{ value: bytes, blob: string \| null }] }] }` |
| `PUT /blob/{blob}`, `application/octet-stream`, the blob's bytes | CBOR `{}`                                                                               |
| `POST /store`, `application/octet-stream`, the value's bytes     | CBOR `{}`                                                                               |
| `GET /blob/{blob}`                                               | Raw bytes with `application/octet-stream`                                               |

Every request and every response carries `VP-Remote-Cache-Protocol: 2`, an error response included. A request without the header comes from a version 1 client, which this server no longer serves. It answers such a request, and one that states a version below 2, with `400`, `Content-Type: application/json`, and a body `{"error": "..."}` that tells the user to upgrade Vite+. A request that states a later version is served.

`POST /store` stores an entry. Its body is the entry's value, with `Content-Type: application/octet-stream` and a `Content-Length`. The `VP-Remote-Cache-Key` header states the key as base64url without padding, in its canonical spelling. A header that is missing or empty, holds other characters or isn't canonical is `400`, and a key over 1 KiB is `413`. The optional `VP-Remote-Cache-Blob` header states the [name of the entry's blob](#blobs).

`PUT /blob/{blob}` uploads a blob's bytes as its body, with the same content type and a `Content-Length`, before the store that names the blob. An upload needs the token that a store needs. A store with a new blob is therefore two requests.

The Worker passes the body of a store or an upload to R2 as it arrives, and its JS reads no byte of it. A write with another content type is `400`, and one without a length is `411`. A write whose body ends before its stated length, or whose R2 write fails, is `503 (unavailable)`.

The server skips what it doesn't know, so a later version can add to a request: the fields of a fetch's body, nested up to 16 levels, and the headers of a store or an upload.

Keys that aren't UTF-8 work. A fetch can name an empty key, and no store can add one: `VP-Remote-Cache-Key` has one byte at least. In a fetch's body, CBOR definite and indefinite maps, arrays and byte strings work, including noncanonical lengths. Chunked strings have a 4,096-chunk bookkeeping limit. The server never decodes a value.

### Fetch

A fetch names one key or more, the ones the client wants most first. The answer has one item for each key that holds live entries, in the request's order, with that key's entries newest first. A key without entries has no item, and a fetch whose keys hold none returns `404`.

The server reads the first 64 distinct keys of a fetch. It adds keys to the answer in order and stops before a key whose entries would take the answer past 8 MiB of values or 128 entries. The first key that holds entries is always answered. A key the server leaves out has no item, like a key without entries, and the client takes it as a miss. The server reads the keys' entries in the request's order and stops after 129 rows. A key can hold more rows than it answers with after its namespace lowered `entries_per_key`, and a fetch of such keys can answer fewer keys than the budget allows.

A key keeps several entries. A store adds an entry for its key; concurrent stores to a key are all kept. When a key has more than its namespace's `entries_per_key` (8 by default, at most 16), the key's least recently used entries are dropped. The client uses the first entry that matches its inputs.

Keys are opaque. `vp run` ends each key in the branch of the run that wrote it, and a run reads the keys of its own branch, its base and the default branch. The server knows none of this.

### Read limit

Reads (`fetch` and `blob`) need no token. A read without one is counted under its namespace and source address: a fetch as the keys it names, a blob download as 1. Past 6,000 keys a minute the address gets `429` with `Retry-After: 60` until the minute ends, and a client takes that as a miss.

A read that carries `Authorization: Bearer <token>` with a GitHub OIDC token of the namespace's repository is not counted. The token's audience must be the namespace's endpoint, as for a store, and its repository and owner IDs the namespace's. The write policy doesn't apply, so a run of any event reads outside the limit. A token that fails a check never refuses a read: the read is counted like one without a token. Pull requests from forks get no token from GitHub, and developers' machines have none, so their reads are counted.

The count comes from the Workers [rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/) `READS`. Cloudflare counts in each of its locations and approximately, so the limit slows a reader down and is no exact quota. An IPv6 address counts as its /64 network. `setup --anonymous-reads` sets another number, and `off` deploys without the limit.

### Blobs

A blob has a name that the client chooses: 1 to 128 characters from `A-Z`, `a-z`, `0-9`, `.`, `_` and `-`, starting with a letter or digit. `vp run` names an archive `sha256-` and the hex SHA-256 of its bytes. The server neither computes nor checks a name. The client compares each download with the hash its result records.

| `VP-Remote-Cache-Blob` | The namespace                                  | Result                                                                            |
| ---------------------- | ---------------------------------------------- | --------------------------------------------------------------------------------- |
| a name                 | has bytes that an upload left waiting under it | The entry names the blob, and the newest waiting bytes replace what the name held |
| a name                 | holds the blob, and no bytes wait under it     | The entry names the blob the namespace already holds                              |
| a name                 | neither                                        | The store returns `404`                                                           |
| absent                 |                                                | The entry has no blob                                                             |

An upload's bytes wait under their name once R2 holds them, for what is left of 15 minutes from the start of the upload. The next store that names the blob takes them: the name then holds the new bytes. When several uploads of a name wait, the store takes the newest, and the older ones end their leases. An upload that started later and whose bytes are still on their way keeps its lease, and a later store takes it. A store looks at the 32 newest uploads of the name: behind 32 newer ones that are still on their way it finds no waiting bytes, although its own upload has finished. Until a store takes them, a download of the name returns what the name held before, or `404`, and the upload's length counts against the byte limits. Cron deletes bytes that no store took, ten minutes after the 15 minutes.

A blob is stored and charged once, however many entries name it, and it goes with the last entry that names it. A run names a blob the namespace holds, without an upload, to file a result it restored from its base branch under its own branch. A name belongs to one namespace.

[RFC 0004](../rfcs/0004-protocol-version-2.md#3-http-api) defines the requests and their status codes. A fetch returns `404` when none of its keys holds a live entry. An unavailable blob also returns `404`, including when its R2 object is missing, and so does a store that names a blob the namespace neither holds nor has bytes waiting for. These responses use plain text. An entry whose value R2 no longer holds is left out of the answer, like an expired one, and the server removes its record after the response. A value of another size, or a read that fails, is a storage failure and returns `503` for the whole fetch.

Errors have `Content-Type: text/plain; charset=utf-8`, except the `400` for a version 1 client. Codes are `400` for invalid input, `401` for invalid/missing/expired tokens, `403` for a signed token that fails write policy, `404` for absent data or unavailable namespaces/routes, `411` for a store or an upload without `Content-Length`, `413` for size limits, `429` for an address past the [read limit](#read-limit), `500` for an incomplete operation, and `503` for unavailable authorization/storage, a write whose body ends early, a fetch whose body fails or takes longer than 5 seconds, a store whose publication guard fails, a namespace whose uploads leave no room, or concurrency admission after a wait for a slot. `503` and `429` include `Retry-After: 60`. A `503` body names its cause in parentheses, such as `Service unavailable (concurrency_limit)`.

All responses disable caching. No CDN cache, R2 public URL, presigned URL, administrative HTTP route, or authentication redirect is exposed. The request host is never used as the JWT audience.

## Local checks

Use the Node.js version in `.node-version` and the repository's pinned pnpm version. The supported runtime range is Node.js `^22.19.0 || ^24.11.0 || >=26.0.0`. From the repository root:

```sh
pnpm install --frozen-lockfile
pnpm check
pnpm smoke
```

The repository created by the deployment button runs the same commands. `pnpm check` generates binding/runtime types, runs Vite+ formatting, lint, and type checks, and runs the existing TypeScript compiler check on all source, operator, benchmark, test, and Vite+ configuration files. `pnpm smoke` runs isolated workerd/D1/R2 tests with `vite-plus/test` and builds the Worker with `cf build`. Tests generate a temporary RSA key and intercept only GitHub's fixed JWKS URL. They need no Cloudflare account, GitHub credentials, or client adapter. CI runs them on Linux.

Vite+ is pinned in `pnpm-workspace.yaml`; `vite.config.ts` configures formatting, linting, and tests. CI uses `voidzero-dev/setup-vp` to install the pinned Vite+ version and the Node.js version from `.node-version`, then runs scripts with `vp run`. With the global CLI, use `vp install --frozen-lockfile`, `vp run check`, and `vp run smoke`. The `packageManager` field selects pnpm for Vite+ dependency commands. A global installation is optional: use `pnpm exec vp <command>` for the local CLI.

`vp test run` runs the test suite once; `vp test` starts watch mode in an interactive terminal. `vp run <task>` runs a project script, so `vp run test` uses the one-shot test script and `vp run check` generates Worker types before checking. After generating types with `vp run types`, you can also run `vp check` directly. `vp run dev` runs `cf dev` and `vp run build` runs `cf build`. Both delegate to the built-in `vp dev` and `vp build`, where the Cloudflare Vite plugin runs the Worker in workerd and writes the Build Output to `.cloudflare/output/v1/`. `cloudflare.config.ts` adapts the bindings, Cron Trigger, and deployment settings in `wrangler.jsonc` for `cf`.

`pnpm dev` starts the dev server with local bindings. Apply the local schema with `pnpm exec cf d1 migrations apply 00000000-0000-4000-8000-000000000000 --local --dir migrations`; the ID is the `INDEX` placeholder in `wrangler.jsonc`. To run the Cron handler, send `POST /cdn-cgi/local/explorer/api/local/scheduled?worker=vp-remote-cache` to the dev server with the JSON body `{"cron":"*/5 * * * *"}`. No namespace is enabled in the template. Use `pnpm test` for a fully initialized, isolated smoke test; it exercises authorized writes without creating a development signing-key bypass in production.

## Setup

For your own service and application repository, use the [self-hosting guide](self-hosting.md). The commands below are the operator reference.

For continuous deployment and smoke tests against one persistent Cloudflare staging environment, follow the [deployment and e2e plan](e2e-plan.md). Internal PRs and main-branch pushes share the same Worker, D1 database, and R2 bucket. A PR whose `migrations/` differs from `main`'s deploys to a Worker, a database and a bucket of its own, runs the smoke tests there and removes them, so staging takes `main`'s migrations only. The difference can come from the PR, from a PR that it is stacked on, or from a migration on `main` that the branch lacks. The plan includes GitHub configuration, the complete test matrix, and manual verification. Closing a PR leaves staging available. Maintainers deploy this repository's production cache manually; see [Production deployment](e2e-plan.md#production-deployment).

Use a dedicated Worker, D1 database, and bucket. The operator's lifecycle rules delete every object in the bucket by age, whatever wrote it. The operator requires `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` in its environment. The token needs account permissions for Workers Scripts, D1, and Workers R2 Storage, plus route/zone permissions if using a custom domain. Enable R2 in the account first. Credentials stay in the operator process and `cf`; they are never stored in namespace policy or passed as command arguments.

Run from this package directory:

```sh
pnpm operator setup --name my-public-cache --namespace docs --repo owner/repository --origin https://my-public-cache.account-subdomain.workers.dev
```

Use the account's actual Workers subdomain. For a custom domain, set `--origin https://cache.example.com`. Setup disables the unused `workers.dev` alias for a custom domain and disables preview URLs. It rejects an R2 bucket with public custom domains and disables its `r2.dev` access.

Setup discovers resources by name, creates missing resources, applies migrations, resolves public repository and owner IDs through GitHub, records the exact audience, installs lifecycle/Cron settings, deploys, and prints the endpoint. Repeated setup does not duplicate resources or re-enable a withdrawn namespace. An incompatible origin or repository is rejected before setup changes existing policies, bucket settings, or saved configuration. Configuration is written to the ignored `wrangler.operator.json`; keep a secure backup of this non-secret file.

A repeated setup differs from the first one in two ways:

- **It keeps the policy of a namespace that exists.** It ignores `--retention-days`, `--byte-limit`, `--entry-limit`, `--entries-per-key` and `--pull-requests` for that namespace, and names each one that differs from the policy it kept: change them with `pnpm operator policy`. `--byte-limit` and `--entry-limit` still set the limits of the deployment.
- **It writes `wrangler.operator.json` anew from the template.** Repeat `--profile` and `--anonymous-reads`, or they return to their defaults. Your own `LIMITS` and `LOG_SAMPLE_RATE` are gone: add them again and run `pnpm operator upgrade`, which keeps them.

Start with Workers Free. The operator defaults to the `free` resource profile: an 8 GB budget, 20,000 entries, and a cleanup batch of 16 per Cron run. Under protocol version 2 each input state of a task is a key, and so is each index list, so a namespace holds more entries than before. A namespace at a limit drops its least recently used entries, so a limit that is too small costs hits: raise `--entry-limit` or `--byte-limit` when `status` shows a namespace at one. Set both above what a day of stores adds (see [Limits and eviction](#limits-and-eviction)). A paid subscription is optional. Setup does not purchase or change a Workers subscription, and R2 must be enabled separately.

Check deployed CPU and usage for your workload. Workers Free currently allows [10 ms of CPU per invocation](https://developers.cloudflare.com/workers/platform/limits/); the Worker's JS reads no byte of a store's or an upload's body, so a write's CPU time doesn't grow with its size. The measurements below come from twenty CI runs from 2026-12-21 to 2026-12-23, each on a new Cloudflare deployment ([RFC 0004](../rfcs/0004-protocol-version-2.md#11-costs-and-risks) names their commits). An upload of a 64 MiB blob took 1 to 5 ms, the store of a 4 MiB value 1 to 8 ms, and a fetch that returns a 4 MiB value 1 to 4 ms. At any size, an upload took at most 12 ms and a store at most 13 ms. Cloudflare reported the CPU time of 1,980 requests, about a third of those sent, and of seven Cron runs. Of the requests, 17 took more than 10 ms: eleven fetches, of 11 to 16 ms, three uploads and three stores. The Cron runs took 4 to 10 ms, each with at most 16 entries, 3 uploads and 12 queued objects to remove. Local CPU measurements are diagnostic, not Cloudflare billing measurements. Select Workers Paid if your workload exceeds Free limits, then run `pnpm operator upgrade`: a version deployed before the change of plan keeps the Free limit.

For a deployment on Workers Paid, explicitly select `--profile paid` when you need the larger cleanup batch of 256 per Cron run. This option does not upgrade the account or increase storage or retention. Select those independently with `--byte-limit` and `--retention-days`. Retention is how long an entry stays after its last use at least, 1–365 days. An entry that nothing reads stays up to half a retention longer. For example:

```sh
pnpm operator setup --name my-public-cache --namespace docs --repo owner/repository --origin https://cache.example.com --profile paid --retention-days 30 --byte-limit 30000000000
```

Set GitHub Actions `id-token: write` only on the trusted publishing job. The token audience must equal the printed endpoint. No cache secret is needed in GitHub. A token with a customized `sub` can work because policy uses signed IDs, ref, visibility, and event claims. A `push` to any branch of the repository stores, except to a merge queue's `gh-readonly-queue/` branch. Tokens for fork repositories, tags, scheduled or manual runs, merge queue runs, `pull_request_target`, or `workflow_run` are denied. PR tokens are denied too, unless the namespace opts in to pull request uploads.

### Pull request uploads

`pull_request` tokens are denied by default. An operator opts a namespace in with `pnpm operator policy --namespace docs --pull-requests on`, or passes `--pull-requests on` to the setup that creates the namespace. `--pull-requests off` withdraws the opt-in. An opted-in namespace accepts a `pull_request` token that passes the same audience, repository/owner ID, and visibility checks as a push and also has `ref` `refs/pull/<number>/merge` and `ref_type` `branch`. The base branch doesn't matter, so a stacked pull request stores too. `pull_request_target`, `workflow_run`, tags, and workflows in fork repositories remain denied.

The opt-in trusts every pull request's job with the whole namespace. `vp run` stores a pull request's results under keys that end in its head branch, and a default-branch build reads keys that end in the default branch, so an unmodified client never gives a default-branch build what a pull request stored. The server doesn't enforce that: keys are opaque to it, and a pull request's token stores under any key. Code from any same-repository PR, including Renovate dependency branches, runs before review. Keep the opt-in off for a repository that doesn't trust every branch's CI with the default branch's builds.

The switch picks an event. A push to any branch stores either way: it runs the workflow file of the pushed commit, and that job's token passes the policy. A Renovate or Dependabot branch whose workflow runs on `push` executes a new dependency's install script with a token that stores under any key. A repository that wants only reviewed code to store limits the storing job itself, with `on.push.branches` or a job `if`.

Pull request entries count against the namespace's byte and entry limits. A full namespace drops its least recently used entries, by the time the server last recorded for each. Near a limit it records a use at most once a day, so the order follows use from a day back: entries that default-branch runs read on earlier days stay, and entries nobody read since go first. Inside one day the order is the order of stores and recorded uses, and a pull request's entry stored an hour ago outranks a default-branch entry whose use was recorded yesterday morning.

Fork PR workflows run in the base repository, so their tokens carry its repository and owner IDs; the server cannot tell them from same-repository PRs. The policy depends on GitHub not granting `id-token: write` to fork PR workflows. GitHub grants write permissions to them only when the repository enables **Send write tokens to workflows from pull requests**, a setting [GitHub offers for private repositories only](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository#enabling-workflows-for-forks-of-private-repositories). GitHub treats Dependabot PRs like fork PRs.

## Limits and authorization

| Resource                            | Default maximum                      |
| ----------------------------------- | ------------------------------------ |
| Each key                            | 1 KiB                                |
| Opaque value, the body of a store   | 4 MiB                                |
| Fetch request                       | 128 KiB                              |
| Keys read by a fetch                | 64                                   |
| Values in a fetch response          | 8 MiB past the first key             |
| Entries in a fetch response         | 128                                  |
| Blob, the body of an upload         | 64 MiB                               |
| Blob name                           | 128 characters                       |
| Longest value that reserves nothing | 4 MiB                                |
| Reads without a token, per address  | 6,000 keys a minute                  |
| Store or upload deadline            | 2 minutes                            |
| Fetch / blob lookup deadline        | 15 seconds                           |
| Fetch body deadline                 | 5 seconds                            |
| Upload lease                        | 15 minutes                           |
| Entries per key                     | 8, at most 16                        |
| Dropped-object/late-upload grace    | 10 minutes                           |
| Object age limit                    | 90 days, or 1.5 × retention + 2 days |
| Sharing a blob by name              | 88 days, or 1.5 × retention          |
| Concurrent writes per isolate       | 32                                   |
| Concurrent reads per isolate        | 32                                   |
| Wait for a write/read slot          | 30 / 10 seconds                      |

The `LIMITS` variable is a JSON object with optional keys `key`, `value`, `fetch`, `answer`, `blob`, `unreserved`, and `deadlineMs`. Set it under `vars` in `wrangler.operator.json` and deploy it with `pnpm operator upgrade`; a repository created by the button has it in `wrangler.jsonc`. Any other name, the earlier `store`, `metadata` and `headers` included, and any value above the default are refused: `setup` and `upgrade` stop before they change anything, and a Worker deployed with one answers every request with `500`. `answer` is the bytes of values in a fetch response. `unreserved` is the longest value whose store reserves no bytes. It defaults to the value limit, so no store reserves unless a deployment lowers it. `LIMITS` can lower the tested ceilings. The fetch limit must hold a key of the key limit and its framing. Raising ceilings requires code changes and new memory, CPU, and account-limit measurements. An upload reserves its length in the namespace, and so does a store of a value longer than a lowered `unreserved`. Such a store's entry replaces its reservation at publication. An upload keeps its reservation until a store takes its bytes or cleanup removes them, and a failed write stays charged until cleanup removes it.

An isolate admits 32 writes at once, stores and uploads together. A write holds no buffer of its body: the Worker passes a store's value and an upload's blob to R2 with one `put` each, as the bytes arrive. A write without a slot waits for up to 30 seconds and then gets `503 (concurrency_limit)`. Reads are admitted by count too, 32 at once, with a wait of up to 10 seconds.

A request whose client leaves gives its slot back at once, and one that waits for a slot leaves the queue. An upload that is cut off this way ends its lease, and a store that published nothing deletes its value object. The Worker learns that a client left through the compatibility flag `enable_request_signal`, which the template sets. A deployment without the flag finishes the work first, for up to 30 seconds.

GitHub authorization uses `jose`, `RS256`, the fixed issuer `https://token.actions.githubusercontent.com`, and its fixed HTTPS JWKS endpoint. The server checks exact string types for audience, repository/owner IDs, visibility, `ref`, ref type, and event. It requires integer `exp`, `nbf`, and `iat`, permits 30 seconds of skew for not-before/issued-at checks, accepts at most a 15-minute token lifetime, and never publishes after expiry. Token headers cannot supply signing-key URLs or embedded keys.

Tokens are limited to 16 KiB. JWKS bodies are limited to 64 KiB, requests to five seconds, cached keys to ten minutes, and refresh attempts to one per 30 seconds per isolate, including failures. Requests that need keys while a refresh runs wait for it and share its result. A refresh goes on when the request that started it ends. The runtime can still drop one: that attempt has no cooldown, and the next request starts another 5.5 seconds after it began. Unknown key IDs cannot cause unlimited refreshes. Missing usable keys fail closed. A maintainer's policy change increments its version; publication checks that version, current scope/deployment state, token expiry, and lease inside the D1 transaction.

Reads need no token, and a fetch reads up to 259 D1 rows, so about 19,300 such requests use D1 Free's 5 million rows read a day; past the allowance every query fails until the next day. The [read limit](#read-limit) holds one address to about 60,000 rows a minute, with fetches of 16 keys that hold 8 entries each, which is an hour and a half for the day's allowance, and a reader with several addresses has that much for each. Workers Free also serves 100,000 requests a day for the whole account, and a `429` is one of them. So the limit doesn't keep a Free deployment available. It bounds one source address, which matters most on Workers Paid: reads are billed there and nothing else stops a reader, and one address at the limit reads at most 48,000 R2 objects a minute. To stay available under a flood of reads, serve the Worker from a custom domain behind a Cloudflare rate limiting rule, which applies before the Worker, or use Workers Paid. `setup --anonymous-reads` lowers the limit for one address. A read token goes through the checks of a store's token, without the visibility and event checks. A fetch that returns an entry counts as a use of it. The server records the use after the response when the recorded one is half a retention old, or a day old in a namespace near a limit. An entry expires a retention and a half after its recorded use, which is its namespace's retention after its last use at least.

## Operations

```sh
pnpm operator status
pnpm operator bind --namespace another-project --repo owner/another-repository
pnpm operator bind --namespace docs --repo owner/repository
pnpm operator policy --namespace docs --writes off
pnpm operator policy --namespace docs --pull-requests off
pnpm operator policy --namespace docs --enabled off
pnpm operator policy --namespace docs --enabled on --writes on
pnpm operator policy --namespace docs --retention-days 30 --byte-limit 30000000000
pnpm operator policy --namespace docs --entries-per-key 16
pnpm operator deployment --byte-limit 30000000000
pnpm operator deployment --writes off
pnpm operator deployment --enabled off
pnpm operator upgrade
```

`bind` refreshes repository display data and owner ID for an existing repository, or registers a new namespace. It never silently moves existing public data to a different repository. It takes no limit and no switch: a new namespace gets the defaults, and `policy` changes them. A command refuses an option or a name that it doesn't read. Per-scope and deployment byte/entry limits all apply; use `--byte-limit` and `--entry-limit` to change them explicitly. `--entries-per-key` sets how many entries a key keeps; a fetch reads up to that many values per key. An upload that is larger than a byte limit returns `413`. So does a store whose entry is larger than one: its value, plus the blob it names. The store is refused before it writes anything, or when it publishes if a limit or the blob changed while its value arrived: no entry that leaves would make room for it.

### Limits and eviction

- **The entry limit counts entries,** each key's several included. Version 1 counted keys.
- **R2 deletes an object at its age limit,** 90 days after its creation, or two days past a retention and a half where that is longer (a retention of 59 days or more), whether or not runs still read its entry. The next run that asks for the entry misses and stores it again.
- **A full namespace drops entries to admit a write.** It drops its least recently used entries until the write fits. An upload makes room for its bytes before it writes, in ten rounds that look at 25,936 entries. If it still doesn't fit, it gets `503 (capacity)`, and the next one goes on from there. A store makes room once its entry exists, in four rounds that look at 1,360 entries for bytes, and the next store goes on where they weren't enough. That eviction fits entries and blobs to the limits and leaves out what uploads reserve. A store into a namespace at its entry limit drops one entry.
- **Lowering a limit below current use costs written rows.** The entries over an entry limit leave with the next stores: a round drops up to 4,096, so one store drops up to 16,384. The bytes over a byte limit leave with the next stores and uploads. Each dropped entry writes 3 D1 rows, 5 with its blob, and one more for each object when Cron deletes it. On D1 Free, which allows 100,000 written rows a day, lower a limit in steps of at most 10,000 entries a day: past the allowance every query fails until midnight UTC, reads included.
- **An upload reserves its length before it writes, and a store reserves nothing.** A reservation must fit beside the entries, the blobs and every other reservation, and a namespace at its byte limit drops entries first to fit an upload. A store that publishes beside an upload drops entries only until entries and blobs fit: no entry that leaves frees a reserved byte. Stored and reserved bytes together can therefore pass the byte limit, by at most what uploads reserve, until stores take the waiting blobs or cleanup removes them (25 minutes after an upload started, at cleanup's next run, for a blob that no store names). A store's value, 4 MiB at most, counts once its entry exists, and the namespace then drops entries until it fits. Until then R2 can hold more than the byte limit by the values of the stores in flight: at most 32 writes of 4 MiB at once per isolate. A failed store deletes its object itself. The few it can't delete, after a lost answer from D1 or a Worker that stopped, stay until R2's age limit. A deployment that lowers `LIMITS.unreserved` makes a store of a longer value reserve its length as an upload does. The byte limits then hold while that store is in flight, and cleanup finds its object when it fails, for 2 more D1 rows written per store. Such a store makes no room when it names a blob, because the entries that leave could be the last to name that blob. Its namespace can then pass the byte limit by the store's value until the entry exists.
- **"Least recently used" goes by the recorded time,** which lags the last use by up to a day near a limit. A namespace whose limits hold more than a day of new entries never drops an entry that was read or stored within the day. Size `--entry-limit` and `--byte-limit` above what a day of stores adds.
- **A namespace with room records a use every half retention,** 3.5 days by default, which is all that expiry needs: 2 D1 rows written per entry in use every 3.5 days. It records daily once it holds four fifths of its entry or byte limit, or once a store found the deployment at four fifths of one of its limits. A namespace that fills its last fifth within a day can drop an entry used up to half a retention after the one it should have dropped.
- **The deployment has limits of its own,** by default the same 8 GB and 20,000 entries as one namespace. When the namespaces together reach one, the namespace that holds the most gives up entries, whichever namespace the store came from. A deployment of several namespaces at their defaults fills as a whole first. To bound each repository on its own, lower the namespaces' limits (in steps, as above) or raise the deployment's until the namespaces' limits add up to less.

`status` reports policy, charged bytes, the bytes that uploads in flight reserve, the numbers of entries, blobs, uploads in flight and objects waiting for deletion, and actual D1 storage. A blob that waits for its store counts as an upload in flight. It warns at 400 MB.

`cleanup_delay_seconds` is how long the oldest row or object that is due has waited for Cron, which runs every five minutes. A number that stays above 600 means that cleanup fails or has a backlog. A purge of many entries makes one, and so does a shorter retention, under which entries count as due since the day it would have expired them. Set provider alerts at 80% of request, CPU, R2 operation/storage, and D1 read/write/storage allowances. Monitor `cleanup_delay_seconds`, `reserved_bytes` and the number of objects waiting for deletion (`garbage`), and pause writes before a backlog reaches the storage ceiling. Public requests and other services in the same account can exhaust allowances even when this cache's byte budget is respected.

Sampled structured logs include request ID, namespace, operation, the protocol version the client stated, hit/miss/error outcome, HTTP status, request/response sizes, duration, the time the request waited for a slot in its isolate, also when it got none (`admission_ms`), D1 rows read and written (`d1_rows_read`, `d1_rows_written`), query latency and storage, and R2 operation attempts. Each Cron run logs a summary with the same two counts. With the read limit deployed, a read's log adds `reader`: `token` for a read with a token of the repository, `anonymous` for a counted one. A read past the limit logs the outcome `read_limit`, and a request that ran out of time or whose client left logs `deadline`. Verified writes add signed repository ID, workflow ref, run ID/attempt, commit SHA, event name, ref, and a pull request's head branch. They exclude tokens, keys, values, blobs, and database errors. Provider transfer metrics account for disconnected downloads; logged response size describes the selected response. A server hit is distinct from a client-validated cache hit.

Two sampling rates apply to these logs. `LOG_SAMPLE_RATE` defaults to `0.1`, for failures too. The template's `head_sampling_rate` of `0.1` applies on top of it, to whole invocations: Workers Logs keeps about 1 request line in 100 and 1 Cron summary in 10. The request log also leaves out what a read writes after its response: 2 D1 rows written and about 7 read for each use it records, and the rows it removes when an object is gone. For D1's daily allowance, watch D1's own metrics, which count every row.

The Worker also logs a warning, `{ operation, error }`, when work fails that no response reports. `LOG_SAMPLE_RATE` doesn't thin out warnings, and `head_sampling_rate` does. Look into these when they repeat:

- **`expiry_failed`, `uploads_failed` and `objects_failed`** of the operation `cleanup`: a step of a Cron run failed, and what it should have removed stays until a later run removes it.
- **`eviction_failed`** of the operation `store`: a store published its entry and then failed to drop others, so the namespace can stay over its entry limit until a later store, and over its byte limit until a later store or upload.

### Cleanup and withdrawal

Every five minutes Cron does three bounded jobs. It removes entries that have been gone for ten minutes: those whose recorded use is a retention and a half old, and those a purge withdrew. It deletes their value objects first and their records after. It removes uploads more than ten minutes after their lease, with the objects they wrote: writes that failed or stopped, and uploaded blobs that no store took. And it deletes the R2 objects of entries that a store dropped, of blobs that left or were replaced, and of removed uploads, once their ten-minute grace period has passed. A failed job is retried on the next run and doesn't stop the others.

An entry leaves when it goes unused for the retention, seven days by default and up to half a retention more; when its key gets more than `entries_per_key` entries; when a store or an upload needs room in its namespace or in the deployment; after a purge; or when a fetch finds its value object gone. When Cron removes an unused or purged entry, it deletes the value object before the record, as above. In the other cases one D1 transaction releases the entry's charge, queues its value object for deletion, and drops its blob when no other entry names it. Object names are never reused, so a late delete can't remove a newer object.

R2 lifecycle rules delete every cache object at an age limit: 90 days after its creation, or two days past a retention and a half where that is longer. Cron deletes the objects of entries that leave. The rule is the backstop for an object that no row names, which Cron never finds: after a D1 database is restored or recreated, after a row is edited by hand, or after a defect. It also takes objects that are still in use. A fetch that finds a value object gone drops the entry, and a download that finds a blob's object gone answers `404` and drops the blob's row. The client takes both as a miss and stores the result again, with an upload of its blob, so an entry in constant use is stored once every 90 days. An object that no row names stays for that long too, and no limit counts it: empty the bucket before you recreate the D1 database. A store shares a blob by name until two days before R2 deletes its object.

The operator writes one such rule per namespace, with prefix `v2_/<namespace>/`, on `setup`, `bind`, `upgrade` and a change of `--retention-days`. A rule for the whole bucket deletes what no namespace's rule covers, at the longest of the namespaces' age limits, 90 days at least. It is for the objects of a namespace that D1 no longer names, after a restore to a point before the namespace was registered: the operator writes no rule for such a namespace. One more rule aborts unfinished multipart uploads after one day. This version starts none, so the rule removes what an earlier version left unfinished. One rule per namespace deletes the objects under `<namespace>/` after one day: those are objects of earlier versions, whose records migration `0004` removed.

To withdraw and delete one namespace:

```sh
pnpm operator purge --namespace docs --confirm docs
```

To delete all deployment data and resources:

```sh
pnpm operator teardown --confirm my-public-cache
```

Purge disables the namespace and records the time: everything stored up to that second is gone for readers, and stays gone when the namespace is enabled again. It writes one D1 row. Cron then removes the records and objects in its batches, and until then they count against the namespace's limits.

Teardown disables access and writes, deletes the Worker, installs a lifecycle rule that deletes every object in the bucket, deletes the D1 database and tries to delete the bucket. R2 refuses to delete a bucket that holds objects and empties it within about two days: run `teardown` again then. These commands require the operator's Cloudflare credentials; no HTTP caller can administer the service.

Public data can include logs, source maps, and input metadata. Only publish results intended for public distribution. Making a GitHub repository private does not withdraw existing cache data; disable/purge its namespace. Disabling writes or changing policy stops pending publication at the D1 guard, and no store takes the bytes of an upload that started before the change. Job cancellation alone does not revoke an already issued bearer token, and downloaded public copies cannot be recalled.

### Upgrade and recovery

Keep the lockfile, the compatibility date and the compatibility flags pinned. Back up `wrangler.operator.json` and the `scopes`/`deployment` policy rows separately from disposable cache data. `status` exports readable policy data. Do not roll back to code that predates a required schema change.

To take a newer version, update the checkout, install its dependencies and run `pnpm operator upgrade`. It applies the migrations, checks that the database has all of them, updates `wrangler.operator.json`, writes the lifecycle rules and deploys the Worker. In a terminal `cf` asks before it migrates: answer No, and `upgrade` stops without a change. In `wrangler.operator.json` it replaces `compatibility_date` and `compatibility_flags` with the template's and keeps your own settings.

Run `upgrade` before the other commands of a new checkout. `bind`, `status`, `purge` and `policy --retention-days` stop with `The database lacks ...` until the database has every migration. `deployment` and `teardown` work before it on every database, so you can stop a deployment at any time. The other `policy` changes work before it on a database that has migration `0003_entries_per_key`.

A repository created by the button takes a newer version with a push: see [Update a repository that the button created](self-hosting.md#update-a-repository-that-the-button-created).

#### From protocol version 1 to 2

Migration `0004_protocol_version_2` moves a deployment to protocol version 2. The upgraded server refuses version 1 clients, starts with an empty cache, and can't go back to version 1 with its database.

1. **Upgrade Vite+ in the repositories that use the cache,** to a release that speaks version 2. The [shared cache RFC](https://github.com/voidzero-dev/vite-task/pull/1115) has such a client send version 1 requests to a version 1 server, so the clients can go first.
2. **Decide which jobs store.** Version 1 took a `push` to the default branch, and with the pull request opt-in a pull request into it. After the upgrade a `push` to any branch stores under any key, and with the opt-in so does a pull request into any base. If only reviewed code should store, limit the storing job with `on.push.branches` or a job `if` before you upgrade: see [Pull request uploads](#pull-request-uploads).
3. **Back up the policies** from the checkout that deployed the running version: keep the output of `pnpm operator status` and a copy of `wrangler.operator.json`. The `status` of a newer checkout stops on a version 1 database.
4. **Correct `LIMITS`** in `wrangler.operator.json`, if you set it. Remove `store`, `metadata` and `headers`, and lower a `key` above 1024. `upgrade` stops before the migration otherwise. Remove `--association-limit` from scripts that call the operator.
5. **Update the checkout, install its dependencies, run `pnpm operator upgrade`** and confirm the migration. You need no second `setup`: `upgrade` adds the [read limit](#read-limit) of 6,000 keys a minute to a deployment that has no setting for it, and prints that it did.

The migration clears the cache data. It keeps the namespaces with their switches, limits, `entries_per_key` and pull request setting, and drops the association limits and the registered branch. No client would read the old entries, since version 2 keys carry a new cache version. The lifecycle rules delete the old objects within about two days.

For up to a minute between the migration and the deployment, the running Worker answers reads with `503`, which clients treat as a miss, and an authorized store with `403`, which the client doesn't send again. If `upgrade` fails in between, run it again at once.

No code from before the migration works with the migrated database. To return to version 1, delete the D1 database (`pnpm exec cf d1 delete <database_id>`) and run `setup` again from a version 1 checkout, for example of [`2fc6309`](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/tree/2fc6309a496099d743a14c3d032d5511b1fa7da8). It creates an empty database with that one namespace. `bind` the others and set your policies again from the backup. A repository that the button created deploys to the database that its `wrangler.jsonc` names, and creates none: after the deletion, revert the upgrade's commit there, run `pnpm exec cf d1 create --name <database_name>`, put the new ID in `wrangler.jsonc` and push. The bucket can stay: version 1's lifecycle rule deletes the objects of version 2 nine days after their creation.

A D1 restore cannot restore deleted R2 objects. A fetch leaves out an entry whose value is missing and removes its record; a missing blob returns `404`. After partial recovery, create a new namespace and retire the old one, or reconcile the entry and blob records and objects before enabling it. Do not restore stale policy over an intentional withdrawal.

## Measurements and release checks

Run `pnpm benchmark` for isolated workerd profiling of a store with cold and with warm JWKS, stores and fetches of 250 KB and 4 MiB values, uploads of 5, 20 and 50 MB and 64 MiB blobs, and the stores of a 4 MiB value that take each waiting blob. Uploads and the stores that follow them run at concurrency one and two. The limits are the defaults, so no measured store reserves. It writes ignored `benchmark-results.json`. The initial run, of the version 1 requests, is in [measurements/local.json](../measurements/local.json).

The benchmark records wall time, V8 CPU samples, and heap/backing-store observations. The runtime hands the body of a store or an upload to R2, and the Worker's JS waits for it. The sampler counts that wait as idle in one run and as CPU in another, so the sampled CPU of a write lies between a few milliseconds and its wall time. Sampling is diagnostic, excludes some native runtime work, and is not Cloudflare's CPU billing metric. Post-operation heap readings are not peak isolate memory. Maximum-sized concurrent requests also pass the local runtime's memory checks, but production CPU, memory, R2/D1 latency, and usage still require a limited trial before a Free-plan release claim. Use [Cloudflare's CPU profiling tools](https://developers.cloudflare.com/workers/observability/dev-tools/cpu-usage/) and deployed request metrics for that gate.

The tests cover protocol fixtures, the headers of a store and an upload, binary identity semantics, all write-policy claim classes, fetches of several keys and their budgets, named and shared blobs, uploaded blobs that wait for their store, the refusal of version 1 clients, JWKS outages/cooldowns, no-blob/empty-blob behavior, atomic concurrent stores, failed publication guards, expiry by disuse, eviction and its accounting, R2 failures, unknown-length cancellation, namespace withdrawal, and deletion retries. No platform is skipped. The Worker deployment template and operator commands are checked locally; actual resource provisioning requires an operator account.

Implementation references: [D1 transactions](https://developers.cloudflare.com/d1/worker-api/d1-database/), [R2 Worker API](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/), and [lifecycle rules](https://developers.cloudflare.com/r2/buckets/object-lifecycles/).
