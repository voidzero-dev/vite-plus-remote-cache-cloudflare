# Deploy a remote cache for your GitHub repository

This guide deploys the service in your Cloudflare account and gives your repository its own cache endpoint. You can bind any **public repository on GitHub.com**. The server permits uploads from GitHub Actions `push` jobs on any branch of that repository. You can also [allow pull request uploads](#allow-pull-request-uploads), with the risk described there. All cache reads are public. Private repositories and other Git providers are not supported.

<!-- README.md, docs/README.md and docs/self-hosting.md hold this same block. Delete it from all three when a released Vite+ speaks protocol version 2. -->

> [!WARNING]
> This server speaks protocol version 2, and as of December 2026 no released Vite+ does (the latest is 1.11.1). `vp run` gets `400` for each request, runs its tasks and stores nothing in this cache. Keep a deployment that is in use at commit [`2fc6309`](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/tree/2fc6309a496099d743a14c3d032d5511b1fa7da8), and don't run `pnpm operator upgrade` or `pnpm operator setup` for it from a newer checkout before a release speaks version 2.

**Status:** Experimental. This repository provides the Cloudflare remote cache server and operator CLI for Vite+ (`vp run`), which shares task outputs across CI runs through a remote cache. See the [Vite+ Remote Caching guide](https://viteplus.dev/guide/remote-caching) for full client setup details.

## Quick start: Deploy to Cloudflare

[![Deploy to Cloudflare](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https%3A%2F%2Fgithub.com%2Fvoidzero-dev%2Fvite-plus-remote-cache-cloudflare)

The button copies this package into a new GitHub repository in your account and connects it to Workers Builds. It provisions a Worker, a D1 database, and an R2 bucket. You do not need a local checkout or GitHub Actions secrets. The repository that hosts the Worker can differ from the application repository that uses its cache. See [Cloudflare's deployment-button guide](https://developers.cloudflare.com/workers/platform/deploy-buttons/).

As of December 2026 nobody has tried the button with protocol version 2. Its template adds a rate limit binding and the variable `CACHE_ANONYMOUS_READS`, which Cloudflare's setup page has to accept. If the button fails, use the [CLI deployment](#cli-deployment).

1. Enable R2 in your Cloudflare account and create a [Workers subdomain](https://developers.cloudflare.com/workers/configuration/routing/workers-dev/). Workers Free is the default; R2 has separate usage allowances and billing.
2. Click the button and connect your GitHub and Cloudflare accounts. Choose a name for the new source repository, Worker, D1 database, and R2 bucket. Use dedicated storage. The storage names can differ from the Worker name.
3. Set the following variables in the setup form. They are public deployment settings, not secrets.

   | Variable                | Value                                                                                                |
   | ----------------------- | ---------------------------------------------------------------------------------------------------- |
   | `CACHE_REPOSITORY`      | Your public GitHub repository, for example `acme/web-app`                                            |
   | `CACHE_NAMESPACE`       | Endpoint namespace; defaults to `cache`                                                              |
   | `CACHE_PROFILE`         | Keep `free`; choose `paid` only when you want the larger cleanup batch                               |
   | `CACHE_ANONYMOUS_READS` | Keys a minute that one address may read without a token; defaults to `6000`, `off` removes the limit |

4. Use `pnpm build` as the build command and `pnpm deploy` as the deploy command. The copied package includes its own dependency versions and lockfile. Use the Node.js version in `.node-version` and the pinned pnpm version. Supported Node.js versions are `^22.19.0 || ^24.11.0 || >=26.0.0`. The root directory in this new repository is `/`.
5. Check the selected build API token's permissions. Deployment needs Workers, D1, and Workers R2 Storage write access. Cloudflare manages the build token, but its [documented default permissions](https://developers.cloudflare.com/workers/ci-cd/builds/configuration/#api-token) do not include D1. Add D1 Edit / Write to that token under **My Profile → API Tokens**, or select a token with these permissions under **Worker → Settings → Build**. Keep the token in Cloudflare; do not add it as a Worker variable or commit it.
6. Deploy. If you changed the token after the first build started, retry the build. The deploy command applies migrations, configures private storage and cleanup, binds your application repository, and checks the public endpoint. A successful log ends with `Deployment checks passed. Cache endpoint: ...`.

For a Worker named `acme-build-cache` on `my-team.workers.dev`, the default endpoint is:

```text
https://acme-build-cache.my-team.workers.dev/projects/cache
```

Use that complete URL as the client endpoint and upload-token audience. Continue with [Connect your application build](#5-connect-your-application-build) below. Opening `/` in a browser returns `404`; the service has no dashboard.

Workers Builds deploys subsequent pushes to the selected production branch. Disable non-production branch builds for this service so preview code does not share production storage. To change the deployment inputs, edit `vars.CACHE_REPOSITORY`, `vars.CACHE_NAMESPACE`, `vars.CACHE_PROFILE`, or `vars.CACHE_ANONYMOUS_READS` in the copied `wrangler.jsonc`, or set the same names as **build variables**. Build variables override the file. Runtime dashboard variable edits alone do not configure the deployment script.

Keep the generated D1 ID and R2 name in `wrangler.jsonc`. Each build reconstructs `wrangler.operator.json` from those bindings and the stored policies. Repeat deployments preserve disabled namespaces and storage budgets. A namespace cannot be reassigned to a different repository. A repository transfer requires an explicit `operator bind`, as described below. Use the CLI path for custom domains.

### Update a repository that the button created

The button creates a separate repository, which gets no updates from this one. To take a newer version:

1. If your copy speaks protocol version 1, do steps 1 to 4 of [the upgrade to version 2](README.md#from-protocol-version-1-to-2). Your `LIMITS` variable is in `wrangler.jsonc`. The backup in step 3 needs the operator CLI: see [CLI deployment](#cli-deployment).
2. Replace the files of your repository with those of this one, and keep your `wrangler.jsonc`. It holds the names of your Worker, database and bucket, the D1 ID and your variables. With the template's file in its place, `pnpm deploy` stops at the placeholder ID.
3. Copy `compatibility_date` and `compatibility_flags` from this repository's `wrangler.jsonc` into yours. `pnpm deploy` takes both from your file and adds nothing to it. A copy made before 2026-12-22 lacks the flag `enable_request_signal`, with which the Worker stops the work of a client that left.
4. Push to the production branch. The push is the upgrade: Workers Builds runs `pnpm deploy`, and `cf` applies the migrations without a question.

A `wrangler.jsonc` without `ratelimits` and `CACHE_ANONYMOUS_READS` gets the default [limit on reads](#limit-reads-without-a-token), 6,000 keys a minute.

The automatic checks verify the new deployment ID, disabled HTTP caching, rejected anonymous uploads, invalid requests, and cache misses. They do not upload data or prove authorized GitHub OIDC writes. The [e2e plan](e2e-plan.md#deploy-to-cloudflare-button) covers the full acceptance checks.

## CLI deployment

Use the following steps for direct deployment or custom domains. If you already deployed with the button, skip to [Connect your application build](#5-connect-your-application-build). To run later operator commands, clone the repository created by the button, install dependencies at its root, set the Cloudflare credentials below, and run `pnpm deploy` once to reconstruct its operator configuration. Run `pnpm operator` commands from that root.

## 1. Prepare the deployment checkout

Clone this repository. Install Node.js 22.19 or newer (`^22.19.0 || ^24.11.0 || >=26.0.0`) and the pnpm version in `package.json`. From the repository root, run:

```sh
pnpm install --frozen-lockfile
pnpm check
pnpm smoke
```

Run all subsequent `pnpm operator` commands from the repository root. This is the service checkout. Your application repository can be a separate checkout; it does not need the Worker source or Cloudflare credentials.

## 2. Prepare Cloudflare credentials

Start with a Cloudflare account on Workers Free and enable R2. A Workers Paid subscription is optional. [R2 has its own free usage allowance and billing](https://developers.cloudflare.com/r2/pricing/), separate from the Workers plan.

Find your account ID using [Cloudflare's account-ID instructions](https://developers.cloudflare.com/fundamentals/account/find-account-and-zone-ids/). This is the account ID, not a zone ID. Also find or create the account's [Workers subdomain](https://developers.cloudflare.com/workers/configuration/routing/workers-dev/). For a URL ending in `my-team.workers.dev`, the subdomain is `my-team`.

[Create an API token](https://developers.cloudflare.com/fundamentals/api/get-started/create-token/) scoped to that account with these permissions:

| Account permission | Access                                                          |
| ------------------ | --------------------------------------------------------------- |
| Workers            | Admin at Workers product scope, to create and manage the Worker |
| D1                 | Edit / Write                                                    |
| Workers R2 Storage | Edit / Write                                                    |

These permissions cover deployment, database migrations, private bucket setup, and lifecycle rules. Accounts using the legacy token permissions can use Workers Scripts Edit / Write for Workers access. With the newer Workers roles, Editor only permits deployment to an existing Worker; initial setup requires product-level Admin. See [Workers roles](https://developers.cloudflare.com/workers/authorization/workers/) and the [API permission reference](https://developers.cloudflare.com/fundamentals/api/reference/permissions/) for the current labels.

Set `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` in the terminal that will run the operator. Enter the token at a hidden prompt so it does not enter shell history.

On macOS or Linux, in Bash or Zsh:

```sh
printf 'Cloudflare account ID: '
read -r CLOUDFLARE_ACCOUNT_ID
printf 'Cloudflare API token: '
read -r -s CLOUDFLARE_API_TOKEN
printf '\n'
export CLOUDFLARE_ACCOUNT_ID CLOUDFLARE_API_TOKEN
```

On Windows, in PowerShell:

```powershell
$env:CLOUDFLARE_ACCOUNT_ID = Read-Host 'Cloudflare account ID'
$token = Read-Host 'Cloudflare API token' -AsSecureString
$env:CLOUDFLARE_API_TOKEN = [System.Net.NetworkCredential]::new('', $token).Password
Remove-Variable token
```

The operator reads these environment variables directly. Putting them in `.dev.vars` or signing in with `cf auth login` alone does not configure the operator. Keep these credentials in the deployment terminal or deployment automation. Application build jobs use GitHub OIDC instead.

`setup` and `bind` look up the repository on the GitHub API, which needs no credentials. GitHub limits unauthenticated requests by client address, so the lookup can fail with `GitHub API failed (HTTP 403)` from a shared address such as a CI runner. If `GITHUB_TOKEN` is set, the operator sends it with the lookup. In GitHub Actions, pass `GITHUB_TOKEN: ${{ github.token }}` to the step; the job needs no extra permission.

## 3. Deploy and bind your repository

Choose the following values. This example uses the public repository `acme/web-app` and a Workers subdomain of `my-team`:

| Option        | Example                                        | Meaning                                                         |
| ------------- | ---------------------------------------------- | --------------------------------------------------------------- |
| `--name`      | `acme-build-cache`                             | Name for the Worker, D1 database, and R2 bucket                 |
| `--namespace` | `web-app`                                      | Repository's cache namespace                                    |
| `--repo`      | `acme/web-app`                                 | GitHub repository allowed to upload; omit `https://github.com/` |
| `--origin`    | `https://acme-build-cache.my-team.workers.dev` | Public service origin, without `/projects/...`                  |

Use dedicated resource names. Replace the example repository and subdomain with your own values, then run:

```sh
pnpm operator setup --name acme-build-cache --namespace web-app --repo acme/web-app --origin https://acme-build-cache.my-team.workers.dev
```

Setup creates or reuses the named resources, applies the schema, keeps R2 private, registers the repository's IDs, and deploys the Worker. The endpoint it prints is:

```text
https://acme-build-cache.my-team.workers.dev/projects/web-app
```

Use that complete endpoint, without a trailing slash, in your client. It is also the exact audience required for upload tokens. The namespace does not have to match the repository name.

Setup writes `wrangler.operator.json`, an ignored file containing resource IDs and deployment settings. Keep it for later operator commands and back it up. It contains no API token. Repeating setup preserves an existing repository binding and does not re-enable a disabled namespace. It writes the file anew: repeat `--profile` and `--anonymous-reads`, and add your own `LIMITS` and `LOG_SAMPLE_RATE` again. Use a separate service checkout and configuration file for each deployment.

Omitting `--profile` selects `free`, with a cleanup batch of 16 per run. Defaults are seven days of retention after an entry's last use (an entry that nothing reads stays up to 10.5 days), an 8 GB byte budget, and 20,000 entries. R2 deletes every object 90 days after its creation, or later for a retention of 59 days or more, so an entry in constant use is stored again once in that time. A blob's upload reserves its length in the byte budget when it starts, beside the entries, the blobs and the other uploads, until a store names the blob or cleanup removes it. A store's value counts once its entry exists, and the namespace then drops entries until entries and blobs fit the budget. A namespace can therefore hold more than its budget for a while: by 4 MiB at most for each store in flight, and by what its uploads reserve. A namespace at a limit drops its least recently used entries to admit a store, by the time the server last recorded for each, which lags the last use by up to a day near a limit. Set both limits above what a day of stores adds, so that no entry read or stored within the day is dropped. The deployment has the same limits by default, shared by every namespace: see [Limits and eviction](README.md#limits-and-eviction) before you bind several repositories. To choose different limits during setup, add options such as:

```text
--retention-days 30 --byte-limit 30000000000 --entry-limit 50000
```

These options set the policy of a new namespace. A repeated setup ignores them for a namespace that exists, prints the ones that differ from its policy, and changes only the deployment's byte and entry limits. Change an existing namespace with `pnpm operator policy --namespace <namespace>` and the same options. A limit below what the namespace holds [costs written D1 rows](README.md#limits-and-eviction).

### Limit reads without a token

Anyone can read a namespace, and every read uses D1 rows. Setup deploys a limit on reads that carry no GitHub token of your repository: 6,000 keys a minute for each source address and namespace. A fetch counts as the keys it names and a blob download as 1. Past the limit the address gets `429` for the rest of the minute, and `vp run` runs the task as after a miss. Reads with a token of your repository are not counted, whatever event started the run.

Choose another number, or no limit, with one more setup flag:

```text
--anonymous-reads 2000
--anonymous-reads off
```

Repeat the flag whenever you rerun setup: without it, setup deploys the default again. In a repository created by the button, set `CACHE_ANONYMOUS_READS` instead: every build deploys that value. Developers who share one office or VPN address share one count. Cloudflare counts in each of its locations and approximately, so treat the number as a brake on one reader, and watch D1's metrics for the real use. The request logs hold `d1_rows_read` for about 1 request in 100: see [Operations](README.md#operations).

The limit doesn't keep a Workers Free deployment available. Cloudflare stops an account's Workers after 100,000 requests a day, refused ones included, which one sender reaches in minutes, and D1 after 5 million rows read. If a flood of reads would hurt you, serve the Worker from a custom domain behind a Cloudflare rate limiting rule, which applies before the Worker, or use Workers Paid. Reads are billed there, and the limit bounds what one address adds to the bill.

### Select Paid when needed

Measure your deployed workload before choosing higher allowances. Workers Free currently allows [10 ms of CPU per invocation](https://developers.cloudflare.com/workers/platform/limits/). The Worker's JS reads no byte of a value or a blob on its way to R2, so a write at the full 4 MiB value and 64 MiB blob limits costs the CPU of a small one. The measurements below come from twenty CI runs from 2026-12-21 to 2026-12-23, each on a new Cloudflare deployment ([RFC 0004](../rfcs/0004-protocol-version-2.md#11-costs-and-risks) names their commits). An upload of a 64 MiB blob took 1 to 5 ms and the store of a 4 MiB value 1 to 8 ms. At any size, an upload took at most 12 ms and a store at most 13 ms. Cloudflare reported the CPU time of 1,980 requests, about a third of those sent, and of seven Cron runs. Of the requests, 17 took more than 10 ms: eleven fetches, of 11 to 16 ms, three uploads and three stores. A cold start is the likely cause, and a server with little traffic may have many. Cloudflare documents [some flexibility](https://developers.cloudflare.com/workers/platform/limits/#cpu-time) for a Worker that passes the limit now and then, and ends the requests of one that passes it consistently. The Cron runs took 4 to 10 ms, each with at most 16 entries, 3 uploads and 12 queued objects to remove. Local benchmark results cannot establish Cloudflare's billed CPU usage. If your workload exceeds Free limits, choose Workers Paid in Cloudflare, then deploy the Worker again with `pnpm operator upgrade`: a version deployed before the change of plan [keeps the Free limit](https://developers.cloudflare.com/workers/platform/limits/#cpu-time).

After choosing Workers Paid, you can rerun your setup command with `--profile paid` to raise the cleanup batch to 256 per run. Preserve your deployment, namespace, repository, origin, and `--anonymous-reads` arguments. The flag changes cleanup batch size only; it does not purchase a subscription or raise storage and retention budgets. You can keep the smaller `free` cleanup profile on a Paid account.

### Use a custom domain

Choose the custom origin during initial setup. For example:

```sh
pnpm operator setup --name acme-build-cache --namespace web-app --repo acme/web-app --origin https://cache.example.com
```

The domain must be in an active Cloudflare zone in the same account. Add Workers Routes write access and Zone read access for that zone to the deployment token. The operator configures a Worker Custom Domain and disables the unused `workers.dev` alias. The resulting endpoint is `https://cache.example.com/projects/web-app`. See [Custom Domains](https://developers.cloudflare.com/workers/configuration/routing/custom-domains/) and [route permissions](https://developers.cloudflare.com/workers/authorization/workers/).

Existing namespaces retain their original origin. Repeating setup with a different origin is rejected. Plan an origin change as a separate deployment and update clients to its new endpoint.

## 4. Check the service

Inspect the deployed repository binding and storage state:

```sh
pnpm operator status
```

In `scopes`, confirm that `scope_id` is `web-app`, `repository` is your repository, and `endpoint` matches the printed URL. `enabled` and `writes_enabled` should both be `1` for a new namespace, and `pull_requests` should be `0` unless you [allowed pull request uploads](#allow-pull-request-uploads). The deployment-level switches must also be enabled.

Check that a store without a token is rejected:

```sh
curl --include --header 'VP-Remote-Cache-Protocol: 2' --header 'Content-Type: application/octet-stream' --header 'VP-Remote-Cache-Key: a2V5' --data-binary value https://acme-build-cache.my-team.workers.dev/projects/web-app/store
```

Expect HTTP `401` with the plain-text body `Invalid credentials`. The server checks a store's headers before its token, so a request without these three gets `400`. Use `curl.exe` in Windows PowerShell. The service has no landing page at `/`; a browser visit there returns `404`.

An empty cache also returns `404` for a valid lookup until an authorized client publishes an entry. A complete integration check must upload from a permitted GitHub Actions job, fetch the same entry without credentials, and compare the returned value and blob. The [HTTP protocol reference](README.md#protocol) defines those requests. The [e2e plan](e2e-plan.md) describes the project's separate shared staging checks.

## 5. Connect your application build

`vp run` needs the complete namespace endpoint and a remote cache mode (`off`, `read`, or `read-write`). Pull request and other read-only CI jobs can read without credentials. For uploads, the job must run in the bound public repository on a `push` to one of its branches. Grant that job `id-token: write`; GitHub documents this [OIDC permission and custom audiences](https://docs.github.com/en/actions/reference/security/oidc). The server speaks protocol version 2 and refuses older clients with a message to upgrade Vite+. Vite+ 1.11.1 shows that message only in `vp run -v` and `vp run --last-details`.

`vp run` requests a GitHub OIDC token whose audience is the endpoint (without a trailing slash), then sends the token as `Authorization: Bearer <token>` with each write. In protocol version 2 the writes are the upload of a blob (`PUT /blob/<name>`) and `/store`. `GITHUB_TOKEN`, personal access tokens, and Cloudflare API tokens are not accepted as cache upload credentials. Tag, merge queue, scheduled and `workflow_dispatch` tokens cannot upload, and neither can a `push` to a merge queue's `gh-readonly-queue/` branch. PR tokens cannot upload unless the namespace [allows pull request uploads](#allow-pull-request-uploads).

### Vite+ configuration

Add `run.cache.remote.url` to your workspace root's `vite.config.ts`:

```ts
import { defineConfig } from 'vite-plus';

export default defineConfig({
  run: {
    cache: {
      remote: {
        url: 'https://acme-build-cache.my-team.workers.dev/projects/web-app',
      },
    },
  },
});
```

With an endpoint configured, `vp run` defaults to `read` mode (downloading hits without uploading). `VP_REMOTE_CACHE_URL` overrides `run.cache.remote.url` (or can be set in CI instead of putting `url` in `vite.config.ts`). To enable uploads, add these settings to the build job that runs on pushes:

```yaml
permissions:
  contents: read
  id-token: write
env:
  VP_REMOTE_CACHE: read-write
```

Keep the job's checkout, Vite+ setup, dependency installation, and `vp run` build steps. For PR builds, keep `VP_REMOTE_CACHE: read` (the default when an endpoint is configured) and omit `id-token: write`, unless the namespace [allows pull request uploads](#allow-pull-request-uploads). Fork PR runs get no token and only read. Use `VP_REMOTE_CACHE=off` or `--remote-cache off` to disable remote caching. The URL is public and can also be stored as a GitHub repository variable (`VP_REMOTE_CACHE_URL`). No Cloudflare secrets or GitHub environment are required for application cache access. See the [Vite+ Remote Caching guide](https://viteplus.dev/guide/remote-caching) for custom headers, per-task opt-out (`cache: { remote: false }`), and verification steps.

A fork has none of your repository's variables, so the variable is empty in a workflow that runs in a fork. `vp run` treats an empty `VP_REMOTE_CACHE_URL` as unset and, with `VP_REMOTE_CACHE` set to `read` or `read-write`, exits with `Remote caching requires cache.remote.url or VP_REMOTE_CACHE_URL`. Either put the URL in `vite.config.ts`, which a fork copies, or turn the cache off where the variable is empty: `VP_REMOTE_CACHE: ${{ vars.VP_REMOTE_CACHE_URL && 'read-write' || 'off' }}`. With the URL set, the server refuses a fork's uploads (`403` for the fork's token, `401` without one), `vp run` prints one line that counts them, and the tasks succeed.

## Add or update repository bindings

One deployment can serve multiple repositories. Add another public repository with a separate namespace:

```sh
pnpm operator bind --namespace shared-ui --repo acme/shared-ui
```

This redeploys the namespace configuration and prints `https://acme-build-cache.my-team.workers.dev/projects/shared-ui`. Configure that repository's client with its own endpoint.

After renaming or transferring a repository, review and refresh its existing binding:

```sh
pnpm operator bind --namespace web-app --repo acme/web-app
```

Use the new repository path after a rename or transfer. `bind` verifies the immutable repository ID and refreshes the owner. To bind an unrelated repository, choose a new namespace.

To pause uploads or withdraw public access:

```sh
pnpm operator policy --namespace web-app --writes off
pnpm operator policy --namespace web-app --enabled off
```

Making the GitHub repository private does not withdraw previously published cache data. Use the operator to disable or purge the namespace. The [operations reference](README.md#operations) covers retention changes, upgrades, backups, purge, and teardown.

## Allow pull request uploads

By default, only `push` jobs on the repository's branches can upload. You can also accept uploads from `pull_request` runs in the bound repository, whatever branch the PR targets:

```sh
pnpm operator policy --namespace web-app --pull-requests on
```

For a new namespace, you can instead add `--pull-requests on` to its `setup` command. `--pull-requests off` withdraws the opt-in, and uploads already in progress then fail to publish. Same-repository PR jobs can then use the upload settings above, including `id-token: write`. `pull_request_target`, `workflow_run`, tags, and workflows in fork repositories stay denied. The [authorization reference](README.md#pull-request-uploads) lists the signed claims the server checks.

Understand the risk before enabling it. `vp run` stores a PR's results under keys that end in the PR's head branch, and a default-branch build reads keys that end in the default branch, so an unmodified client never gives a default-branch build what a PR stored. The server doesn't enforce that: a PR's token can store under any key. Code from any PR branch in your repository, including Renovate dependency branches, runs before review, so enable the opt-in only when you trust every branch's CI with the default branch's builds. With the opt-in off, a push to any branch still uploads: to keep unreviewed branches from storing, limit the job that sets `VP_REMOTE_CACHE: read-write` with `on.push.branches` or a job `if`. PR entries count against the namespace's byte and entry limits. A full namespace drops its least recently used entries, so watch `pnpm operator status` and raise `--entry-limit` or `--byte-limit` when PR uploads push out entries you still need.

Fork PR runs carry your repository's IDs, so the server cannot tell them from same-repository PR runs. It relies on GitHub not granting `id-token: write` to fork PR workflows. GitHub grants fork PR workflows write permissions only when **Send write tokens to workflows from pull requests** is enabled, a setting [it offers for private repositories only](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository#enabling-workflows-for-forks-of-private-repositories).

## Troubleshooting

| Symptom                                   | Check                                                                                                                                                                                                                                          |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Setup cannot find the repository          | `--repo` must be an existing public GitHub.com `owner/repository`                                                                                                                                                                              |
| Cloudflare API returns `403`              | Token permissions, account scope, and R2 activation                                                                                                                                                                                            |
| Namespace requests return `404`           | Exact endpoint, namespace, and scope/deployment switches; fetch misses are also `404`                                                                                                                                                          |
| A task prints `remote cache fetch failed` | `vp run --last-details` names the cause. `HTTP status 400` with a message to upgrade Vite+ means that the client speaks an older protocol version than the server: use a Vite+ release that speaks version 2                                   |
| A read returns `429`                      | The address read more than its keys a minute without a token: wait a minute or raise `--anonymous-reads`; a client that sends the job's GitHub token on reads is not counted                                                                   |
| A store or upload returns `400`           | Plain text, without the JSON `error`: the write's headers. A store and a blob upload need `Content-Type: application/octet-stream`, and a store a `VP-Remote-Cache-Key` in base64url without padding                                           |
| A store or upload returns `401`           | Missing, invalid, or expired GitHub OIDC token                                                                                                                                                                                                 |
| A store or upload returns `403`           | Token audience, repository/owner IDs, `push` event to a branch or PR opt-in, and write switch                                                                                                                                                  |
| A store or upload returns `411`           | The request has no `Content-Length`; `vp run` sends one, so check proxies and other clients                                                                                                                                                    |
| A store or upload returns `503`           | Concurrent writes, storage availability, and policy changes; inspect `pnpm operator status`                                                                                                                                                    |
| `vp run` does not contact the service     | Check `run.cache.remote.url` (workspace root) or `VP_REMOTE_CACHE_URL`, confirm mode is not `off` (`VP_REMOTE_CACHE` / `--remote-cache`), verify the task is cacheable and not `cache: { remote: false }`, and inspect `vp run --last-details` |

The `REMOTE_CACHE_*` variables in this project's staging workflow configure its own test deployment. They are not application-client settings. Use the dedicated resources and namespace you created above for your repository.
