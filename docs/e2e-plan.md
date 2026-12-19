# Cloudflare staging deployment and e2e verification

This plan checks the service through its public HTTP endpoints after deployment to Cloudflare. A deployment dry run or a passing Miniflare test is not evidence of a successful Cloudflare deployment.

## Deploy to Cloudflare button

The [self-hosting quick start](self-hosting.md#quick-start-deploy-to-cloudflare) uses Cloudflare's deployment button. Its `pnpm deploy` command reuses the provisioned `INDEX` and `ARTIFACTS` bindings, applies migrations, registers the selected public repository, disables public R2 access, installs lifecycle rules, and deploys the Worker. Free is the default.

Automated regression checks cover independently named resources, an empty D1 database, repository binding, optional Paid cleanup batches, retries from a clean checkout, preserved withdrawal and quotas, rejected repository reassignment, missing storage, and placeholder IDs. Post-deployment HTTP checks require the current deployment ID and `Cache-Control: no-store`. They check an anonymous upload (`401`), malformed fetch (`400`), and a valid cache miss (`404`). A disabled namespace must continue to answer the upload with `404`. Polling allows for route/revision propagation and fails the build if checks never pass. These checks do not publish data or validate authorized uploads.

Linux CI also installs with the frozen lockfile, checks types, runs the tests, and bundles the Worker, as the repository created by the button does.

Before releasing the button, complete this live acceptance exercise in a dedicated account or with dedicated test resources:

1. Use the package URL at the candidate commit in Deploy to Cloudflare. Start from an account with R2 enabled and a Workers subdomain. Use Workers Free first.
2. Choose distinct Worker, D1, and R2 names, and bind a public application repository different from the Worker source repository. Confirm build-token permissions, including D1, and the default build/deploy commands.
3. Confirm migrations, private bucket settings, cleanup rules, correct repository IDs and audience, and successful HTTP checks. Inspect build logs and the copied repository for credential leaks.
4. Push an update to the new source repository. Confirm the same resources and data remain, and the checks observe the new deployment ID. Retry after a failed deployment without creating duplicate resources.
5. Disable the namespace, redeploy, and confirm it remains unavailable. Restore it explicitly before testing uploads. Confirm an invalid repository and insufficient D1 permissions fail the build without a success message.
6. From a `push` job in the bound application repository, upload a small value and blob with a real GitHub OIDC token. Read both anonymously and compare bytes. Confirm a PR token cannot upload: a new namespace takes no pull request uploads. This is separate from the unauthenticated deployment checks.
7. Keep non-production builds disabled, then check deployed CPU and account usage. Exercise maximum payloads and Paid separately using the release matrix below.

Local tests cannot prove the Cloudflare setup form, resource provisioning, build-token injection, or Free-plan CPU behavior. Record the live build URL and results when this exercise is complete. The shared staging workflow below continues to validate the service independently of this user deployment path.

## Deployment flow

`.github/workflows/remote-cache-deploy.yml` runs for every PR and push to `main`. It also supports manual runs from the default branch.

1. Check the exact source commit with `vp run check` and `vp run smoke`.
2. Create or update the shared staging Worker, D1 database, and R2 bucket. Apply D1 migrations.
3. Check that the R2 bucket has no public domain. Seed public test fixtures through the authenticated operator API.
4. Run smoke tests against the deployed HTTP endpoints. Every response must identify the expected commit and workflow attempt through `X-Remote-Cache-Deployment`.
5. Save a JSON report and manual fixtures as a seven-day workflow artifact.
6. Update one PR comment with the commit, result, endpoint, artifact link, and manual instructions. A failed or skipped deployment never gets a ready message.

All internal PRs, main-branch pushes, and manual runs use `<prefix>-staging` for the Worker, database, and bucket. One database serves them all, so a migration reaches it from the default branch only: an internal PR that changes a file under `migrations/` runs the local checks and deploys nothing, and its summary says so. The migration is first applied to staging by the main-branch run after the merge. The default name is `vp-cache-ci-staging`. Setup reuses existing resources. This single environment has four public namespaces: `e2e`, `other`, `manual`, and `limited`. `limited` holds no data: the check of the read limit sends its flood there, so no other check's reads are counted with it. Resources contain synthetic data only and are separate from production.

The workflow uses one `remote-cache-staging` concurrency group for all branches. It finishes deployment, smoke tests, and PR notification before another run can replace staging. It does not cancel a run in progress. An obsolete PR commit cannot start deployment or replace its PR comment. A later run from any PR or `main` replaces the code and manual fixture at the same URL. Manual checks must compare the response deployment ID with the saved manifest. Closing a PR leaves the staging resources in place.

## GitHub and Cloudflare setup

Use a dedicated Cloudflare staging account or dedicated resources in an account that permits this CI workload. Workers Free is the default starting point. Staging uses the `free` operator profile unless `REMOTE_CACHE_PROFILE=paid` is explicitly configured. The profile controls cleanup batch size; it does not purchase or change a subscription. Validate deployed CPU and usage against the account's limits, and select Workers Paid if the workload needs it. Passing local tests does not establish that maximum payloads fit Free.

Add these repository secrets under **Settings → Secrets and variables → Actions**. Repository write access is sufficient. The workflow does not require a GitHub environment:

| Secret                  | Purpose                                                                      |
| ----------------------- | ---------------------------------------------------------------------------- |
| `CLOUDFLARE_ACCOUNT_ID` | Account that owns the staging resources                                      |
| `CLOUDFLARE_API_TOKEN`  | Account-scoped Workers Scripts, D1, and Workers R2 Storage write permissions |

Use the GitHub CLI from an interactive terminal to enter each secret at its prompt:

```sh
gh secret set CLOUDFLARE_ACCOUNT_ID --repo voidzero-dev/vite-plus-remote-cache-cloudflare
gh secret set CLOUDFLARE_API_TOKEN --repo voidzero-dev/vite-plus-remote-cache-cloudflare
```

Set these **repository variables**, which the notification job also needs:

| Variable                         | Value                                                                                                                           |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `REMOTE_CACHE_WORKERS_SUBDOMAIN` | Account subdomain only, for example `example` for `example.workers.dev`                                                         |
| `REMOTE_CACHE_RESOURCE_PREFIX`   | Optional; defaults to `vp-cache-ci`. A custom prefix must end in `-ci` and use at most 34 lowercase letters, digits, or hyphens |
| `REMOTE_CACHE_PROFILE`           | Optional; defaults to `free`. Set to `paid` to opt into larger cleanup batches on a Workers Paid account                        |
| `REMOTE_CACHE_DEPLOY_ENABLED`    | Set to `true` after the repository secrets, variables, and Cloudflare account are ready                                         |

Enable R2 in the account. The token must allow resource provisioning, updates, and fixture data access. No custom domain or DNS permission is needed. Do not attach production bindings or secrets to the staging Worker.

The workflow exposes Cloudflare credentials only to deployment and smoke-test commands. Dependency installation runs before those credentials enter the step environment. Internal PR contributors must be trusted to change deployment code. Fork PRs and PRs opened by bots, such as Dependabot and Renovate, run local checks without Cloudflare credentials, because a dependency update brings in third-party code that nobody has reviewed yet. Their check summary explains why staging deployment is unavailable; they receive no deployment comment. To deploy a fork or bot change to staging, a maintainer must copy the reviewed commit to a branch in this repository and open a PR.

GitHub can suppress `pull_request` workflows when a PR has merge conflicts. Resolve the conflicts to run its checks and deployment. Manual deployment dispatches use the default branch and cannot select an arbitrary PR revision. There is no closed-PR trigger, resource teardown job, or cleanup workflow.

## Authorization and test levels

The production write policy requires a real GitHub token with the registered repository and owner IDs and the exact namespace audience, from a `push` to a branch of the repository, or from a `pull_request` of the repository when its namespace opts in to [pull request uploads](README.md#pull-request-uploads). Tokens of `workflow_dispatch` and merge queue runs cannot pass this policy. A namespace takes no pull request uploads by default. Staging opts its namespaces in, so that one PR check stores with the run's own token, turns the uploads off for the `e2e` namespace, checks that the server rejects the token, and turns them on again. GitHub signs the event claim; the test runner cannot change it. A read needs no token, and the write policy doesn't apply to one that carries a token: the check of the [read limit](README.md#read-limit) reads `limited` with the run's own token, whatever its event.

| Level                        | Trigger                               | What it proves                                                                                                                                                                |
| ---------------------------- | ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Local regression             | Every normal CI run, on Linux         | Protocol, storage state transitions, failures, and the e2e driver against workerd/D1/R2 emulators                                                                             |
| PR staging smoke tests       | Related changes in an internal PR     | Deployment revision, migrations, private R2, the protocol version, real public HTTP reads, one real pull request store, real rejected OIDC writes, policy changes, and expiry |
| Main staging smoke tests     | Related push to `main`                | All PR cases but the pull request store, plus real authorized HTTP stores, named and shared blobs, multipart uploads, concurrency, and a full namespace                       |
| Manual staging smoke tests   | Default-branch workflow dispatch      | The same public-read checks as PR runs, and a rejected write with the run's own token                                                                                         |
| Release / incident exercises | Maintainer-controlled staging session | Maximum payloads, real Cron, long-running limits, provider outages, lifecycle delays, restore, rollback, and hostile workflow identities                                      |

The runner obtains tokens directly from GitHub with `id-token: write`. It checks the token request host, rejects redirects, bounds responses, and caches each audience separately for three minutes. Tokens remain in memory. Reports and artifacts contain no GitHub or Cloudflare credentials. The Worker has no alternate issuer, test signing key, administrative HTTP endpoint, or weakened write policy.

The runner seeds R2 objects and their `entries` and `blobs` rows for read tests through the authenticated Cloudflare API. This validates reads independently of upload authorization. Seeded fixtures do **not** count as successful `/store` coverage. PR runs report one authorized HTTP store, by a pull request token. Only main-branch push runs report the other authorized HTTP write coverage.

## Automated case matrix

“Local” refers to the existing regression suite and the new shared e2e-driver tests. “PR” and “Main” refer to smoke tests against the shared Cloudflare staging environment.

Status assertions follow the [local RFC](../rfcs/0001-remote-cache.md#4-http-api-mapping) and the [protocol](README.md#protocol). A fetch whose keys hold no entry and an unavailable blob return plain-text `404`. A fetch leaves out an entry whose value object R2 no longer holds, and returns `404` when no entry is left. A fetch that reads a value object of another size, or whose read fails, returns `503`. A store that states no `Content-Length` returns `411`. Every request carries `VP-Remote-Cache-Protocol: 2`, and every response states it.

| Case                                             | Local                         | PR                            | Main                      | Required result                                                                                                                                                                                             |
| ------------------------------------------------ | ----------------------------- | ----------------------------- | ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Exact source revision                            | Yes                           | Yes                           | Yes                       | Expected deployment ID on responses; fail if the URL serves another revision                                                                                                                                |
| Migrations and private R2                        | Yes                           | Yes                           | Yes                       | Setup succeeds, seeded data works, `r2.dev` is disabled, and custom R2 domains are absent                                                                                                                   |
| Protocol version                                 | Yes                           | Yes                           | Yes                       | A fetch, store, or blob request without `VP-Remote-Cache-Protocol`, or a fetch that states `1` or no number, gets `400` with a JSON `error` message; an unknown route still gets `404`                      |
| Anonymous lookup                                 | Yes                           | Yes                           | Yes                       | `200` CBOR `results` with the key, the opaque value, and the blob's name; the name downloads the blob's bytes                                                                                               |
| Several keys                                     | Yes                           | Yes                           | Yes                       | Items follow the request's order with each key's entries newest first; a key without entries has no item, a repeated key counts once, and an unknown request field is ignored                               |
| Many keys                                        | Yes                           | Yes                           | Yes                       | One fetch of 40 keys returns the ten values of the nine keys that hold entries, more R2 reads than a Worker starts at a time                                                                                |
| Read-only accounting                             | Yes                           | Yes                           | Yes                       | Reads change neither the entry's row nor charged bytes and entry counts                                                                                                                                     |
| Missing entry/blob                               | Yes                           | Yes                           | Yes                       | Plain-text `404`, without redirects, also when none of a fetch's keys holds an entry                                                                                                                        |
| Namespace isolation                              | Yes                           | Yes                           | Yes                       | Another namespace cannot resolve the key or the blob's name                                                                                                                                                 |
| Malformed / oversized fetch                      | Yes                           | Yes                           | Yes                       | `400` for invalid CBOR, no keys, a version 1 body, or a key that isn't bytes; `413` for a key over 1 KiB; no truncation                                                                                     |
| Read limit                                       | Yes                           | Yes                           | Yes                       | Fetches without a token reach `429` with `Retry-After: 60`, and so does a download; a fetch and a download with the run's token for `limited` get `404`; `e2e` and `other` still serve the address          |
| Read limit counts, addresses, and token classes  | Yes                           | The run's own token           | The run's own token       | Local tests hold what a read counts, the count of each address and namespace, an IPv6 /64 as one address, every token that leaves a read anonymous, and what an isolate remembers                           |
| Missing or forged token                          | Yes                           | Yes                           | Yes                       | `401`, no upload reserved, and no new entry                                                                                                                                                                 |
| Wrong audience                                   | Yes                           | Yes                           | Yes                       | A real signed token for another namespace gets `403`                                                                                                                                                        |
| Dispatch token                                   | Yes                           | No                            | Applicable on manual runs | `403`, no upload reserved, and no new entry                                                                                                                                                                 |
| Pull request token                               | Yes                           | Yes                           | No                        | A real PR token stores, and gets `403` while the namespace's pull request uploads are off                                                                                                                   |
| Immediate scope withdrawal                       | Yes                           | Yes                           | Yes                       | Existing metadata/blob reads get `404` without redeployment; restore re-enables reads                                                                                                                       |
| Missing or resized live value / blob object      | Yes                           | Yes                           | Yes                       | A fetch leaves out an entry whose value is missing, gets `404` if no entry is left, and the row goes; a resized value gets `503`; blob download gets `404`; restore works                                   |
| Real authorized store                            | Emulated GitHub keys          | No                            | Yes                       | GitHub-signed main-branch push token permits `/store`                                                                                                                                                       |
| Opaque / empty fields                            | Yes                           | Read fixtures                 | Yes                       | Preserve binary values; an entry without a blob has `null`, and an empty blob has a name                                                                                                                    |
| Missing request length                           | Yes                           | Yes                           | Yes                       | A store with a streamed body, which states no `Content-Length`, gets `411` after authorization and adds no entry; where Cloudflare's edge adds the length, the store succeeds. No upload is left either way |
| Named blob                                       | Yes                           | Read fixtures                 | Yes                       | A store's bytes download under the name it gives them, `sha256-` and the hex SHA-256 of the bytes; new bytes under the name replace them                                                                    |
| Shared blob                                      | Yes                           | No                            | Yes                       | A store that names a blob without bytes shares it, charged once; a name the namespace lacks gets `404` and bytes without a name get `400`, with no upload reserved                                          |
| Added entries                                    | Yes                           | Read fixtures                 | Yes                       | A key lists its entries newest first; an older entry keeps its blob bytes                                                                                                                                   |
| R2 multipart upload                              | Yes                           | No                            | Yes                       | Upload more than 5 MiB; download and compare the SHA-256 digest                                                                                                                                             |
| Concurrent same-key stores                       | Yes                           | No                            | Yes                       | The key keeps both entries, each with its own value and blob                                                                                                                                                |
| Malformed store / full namespace                 | Yes                           | No                            | Yes                       | `400` for a truncated upload; `413` for a store over 64 KiB and over the byte limit; a full namespace takes such a store and a smaller one, and drops only entries used less recently than the run's        |
| Maximum payload concurrency                      | Yes                           | No                            | Release exercise          | Two simultaneous 64 MiB blobs with 4 MiB values succeed and preserve digests                                                                                                                                |
| Expired entry                                    | Yes                           | Yes                           | Yes                       | A fetch stops returning the entry immediately                                                                                                                                                               |
| Real Cron deletion                               | Direct scheduled-handler call | No                            | Release exercise          | Scheduled cleanup deletes the entry's row with its value object in one run and the blob's object after its grace period, and preserves accounting                                                           |
| JWT claim classes / clock bounds / JWKS failures | Yes                           | Real wrong audience/event     | Real valid identity       | Full forged/fork/owner/visibility/ref/event/time matrix remains in local tests; controlled live identity exercises supplement it                                                                            |
| R2 failure injection / lease and policy races    | Yes                           | Selected missing-object cases | Selected byte limit cases | Local deterministic failures never publish partial state or release charges before deletion                                                                                                                 |
| Operator retries, purge, and teardown            | Yes                           | Provisioning path             | Provisioning path         | Retry setup without duplicate resources; recover interrupted policy checks; refuse unrelated resources; purge by one written row; repeat teardown until the bucket is gone                                  |

Main smoke runs have 18 grouped checks, PR smoke runs have 13, and manual smoke runs have 11. A group can contain several requests and assertions. All modes check that the advertised manual endpoint serves its expected fixture, and the read limit. The runner takes the limit from the configuration that setup wrote, and a deployment set up with `--anonymous-reads off` has no check of it: each mode then has one check fewer. Local driver tests repeat the three smoke modes against reused storage and retain the 19-group full suite, including maximum payloads and a directly invoked scheduled handler. Routine deployments do not wait for real Cron or run the maximum-payload case. Those require a controlled release exercise on Cloudflare.

## Pass criteria and failure evidence

Every executed assertion must pass. The e2e command exits nonzero on failure. `report.json` records each completed group, its status, duration, deployment ID, endpoint, and authorization mode. The workflow uploads partial reports after failures too. Reports use generic error classes; credentials and opaque request bodies are excluded.

Deployment readiness permits two minutes for the expected revision and fixture to appear. Normal HTTP requests have a 30-second deadline; stores have 130 seconds. Behavior tests do not retry failed writes or turn errors into passes. Smoke tests poll in three places: for deployment readiness, for up to 30 seconds while the server deletes the rows of entries whose value objects are missing, which it does after its response, and for the first `429` of the read limit. Cloudflare counts in each of its locations and approximately, and a count belongs to its minute. So the check sends fetches of 64 absent keys to `limited`, 16 at a time, until one is refused. It fails when the fetches have named seven times the limit and none was refused. The reads with the run's token follow, and then a download without a token, which must be refused. When it is still served, the check starts again with the flood, three times at most. A run that starts within the minute of an earlier one finds its address past the limit already, and passes.

Smoke tests check that a fetch stops returning an expired fixture immediately. The service’s normal Cron schedule later deletes the entry with its value object, then its blob's object ten minutes after the blob left, and releases accounting. A separate release exercise must verify real Cron execution: the entry, its blob, and both R2 objects disappear, and charged bytes match the totals of what uploads reserve, entries, and blobs. A directly invoked local scheduled handler does not prove the deployed schedule works.

Use the artifact and workflow logs to identify the first failed group. For server diagnosis, correlate `X-Request-Id` with sampled Worker logs. Do not retry a failed assertion solely to obtain a green result. A new run should follow a fix or an identified transient deployment issue.

## Manual verification from a PR

1. Wait for the PR comment to say that Cloudflare staging deployment and smoke tests passed. Confirm that its commit is the current PR head.
2. Open the linked workflow run. Download its `remote-cache-e2e-<run-id>-<attempt>` artifact and extract the files.
3. Read `manual-manifest.json`. It contains the expected deployment ID, endpoint, blob URL, and expected public fixture contents.
4. From the extracted directory, set `CACHE_ENDPOINT` to the manifest's endpoint and run:

```sh
curl --fail-with-body --silent --show-error \
  --dump-header fetch-headers.txt \
  --header 'Content-Type: application/cbor' \
  --header 'VP-Remote-Cache-Protocol: 2' \
  --data-binary @manual-fetch.cbor \
  "$CACHE_ENDPOINT/fetch" --output fetch-response.cbor
```

5. Check `X-Remote-Cache-Deployment` against the manifest. Check `Content-Type: application/cbor`, `Cache-Control: no-store`, and `VP-Remote-Cache-Protocol: 2`. Decode the response with a CBOR tool; expect `results` with one item for the key, whose first entry has the manifest's value.
6. Use `curl --fail-with-body --header 'VP-Remote-Cache-Protocol: 2' --dump-header blob-headers.txt --output blob.txt` with the manifest's `blob_url`. Compare the downloaded text with `blob_utf8`.
7. Run `curl --silent --show-error --include --header 'VP-Remote-Cache-Protocol: 2' --request POST "$CACHE_ENDPOINT/store"` without credentials. Expect plain-text `401`, not a login page or redirect. The same request without the header gets `400` and a JSON message to upgrade Vite+.

For a CBOR decoder already available in this repository, run this from the repository root after dependency installation, replacing the file path:

```sh
node --input-type=module -e 'import { readFileSync } from "node:fs"; import { decode } from "cborg"; console.log(decode(readFileSync(process.argv[1])))' /path/to/fetch-response.cbor
```

Staging rejects publication tokens from manual workflows, and only a workflow run can request a pull request's token. Use a main-branch push to validate successful publication. The manual namespace contains synthetic public data and expires after one day unless another run refreshes it. If the deployment ID differs from the manifest, another run has replaced staging; use the artifact for the currently deployed revision.

## Persistent resources, retries, and test data

Staging has a 2 GB byte budget and room for 1,000 entries. Expired entries remain charged until Cron removes them, and so does what an upload in flight reserved: the length of a request over 64 KiB, and nothing for a shorter one. After verification, the runner expires the `e2e` and `other` entries by setting their last use to 0, which leaves them gone for longer than the ten-minute grace. Cron's next runs delete them with their value objects, 16 entries a run on the Free profile, and it deletes a blob's object ten minutes after the last entry that named the blob. The runner also ends the leases of the uploads in flight, which Cron removes after the same ten-minute grace. It retains the `manual` fixture for developer checks. `limited` holds no entry, so the flood of the read limit check writes no row. A fetch of 64 absent keys there reads 3 D1 rows, and a refused one none: at 6,000 keys a minute the flood is 94 served fetches, about 300 rows read a run, and about 2,000 when the first refusal comes at seven times the limit. Retention and Cron bound test data growth, and a full namespace drops its least recently used entries; the workflow never deletes the Worker, database, or bucket.

Subsequent runs restore CI-owned policy switches and limits in case a prior process stopped during a withdrawal, pull request, or byte limit check. Setup retries discover resources by name and apply outstanding migrations. Closing a PR has no effect on staging. No environment teardown or cleanup command is required.

Staging policies belong to CI. Do not use these names for an operator-managed production cache. Monitor storage, deletion backlogs, and Cloudflare allowances. Resource budgets do not guarantee zero cost. Set `REMOTE_CACHE_DEPLOY_ENABLED=false` to stop automatic deployments; the existing staging environment remains available.

## Production deployment

`.github/workflows/remote-cache-production.yml` deploys this repository's production cache. It runs only when a maintainer starts it from **Actions → Remote cache production → Run workflow** on `main`. Pushes and PRs never deploy production. Before starting it, check that the commit's main-branch staging run passed.

The workflow repeats `vp run check` and `vp run smoke`, then runs `vp run ci:deploy production`. `scripts/ci/production.ts` names the Worker, D1 database, and R2 bucket. `.github/production-repositories.jsonc` maps each cache namespace to a public GitHub repository. The command refuses other repositories, branches, and events, so repositories created by Deploy to Cloudflare cannot run it. Staging and production share `scripts/ci/deploy.ts`. Setup creates or reuses the named resources, applies migrations, and binds each namespace; then the Worker deploys once. Every namespace endpoint must then serve the new deployment ID. The run summary and the `production` environment list the endpoints, for example `https://voidzero-remote-cache.<subdomain>.workers.dev/projects/rolldown`.

To bind another repository, add `"namespace": "owner/repository"` to `.github/production-repositories.jsonc`, merge the change, and run the workflow. Only public repositories can publish. The list decides which namespaces serve reads and accept uploads: each deployment enables every listed namespace and disables every other namespace, so a `pnpm operator policy` change lasts only until the next deployment. To withdraw a repository, remove its entry and run the workflow. For an immediate stop, also run `pnpm operator policy --namespace <namespace> --enabled off`. Data in a disabled namespace expires with its retention; `pnpm operator purge` withdraws it at once, and it stays gone when a later deployment enables the namespace again. Deployments never change the cache-wide `pnpm operator deployment` switches or move a namespace to another repository. To roll back, revert the change on `main` and run the workflow. The workflow deploys only the current head of `main` and refuses a re-run of an earlier run: a re-run deploys its original commit, including that commit's repository list and pull request opt-ins, so it would silently undo later withdrawals and opt-outs. Runs made before this check was added don't have it, so don't re-run them.

An entry can also be an object. `{ "repository": "owner/repository", "pullRequests": true }` also accepts uploads from `pull_request` runs in that repository, whatever their base branch; `"owner/repository"` is short for `"pullRequests": false`. Each deployment also sets every namespace's pull request opt-in from the list, overriding `pnpm operator policy --pull-requests`. Only the `-replay` namespaces, which replay other repositories' CI in forks, have it. Code from any same-repository PR, including Renovate dependency branches, runs before review, and its token stores under any key, the keys that default-branch builds read included. `vp run` stores a pull request's results under keys that end in its head branch, which default-branch builds don't read, but the server doesn't enforce that. Enable the opt-in only for a repository whose maintainers trust every branch's CI with the default branch's builds. Fork PRs stay out only because GitHub does not grant their workflows `id-token: write`; see [Pull request uploads](README.md#pull-request-uploads).

Production uses the same `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` secrets as staging. Secrets in the `production` environment take precedence, so a production-only token can replace them without workflow changes. Internal PR staging runs receive the repository secrets; while both environments share one token, anyone who can push a branch here can change production resources. Add required reviewers to the `production` environment to approve each deployment.

Operator commands read `wrangler.operator.json`, which the workflow does not keep. To recreate it, check out the deployed commit and repeat `pnpm operator setup` with the Worker name from `scripts/ci/production.ts` and an entry from `.github/production-repositories.jsonc`. Setup redeploys that checkout.

## Release and incident exercises

Before a production release, record the commit, workflow URL, Cloudflare plan, region, and outcome for these controlled staging exercises:

| Exercise                           | Procedure and acceptance criterion                                                                                                                                                                                                                                                      |
| ---------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Provider failure and recovery      | Restrict D1/R2 access in staging, exercise reads and stores, then restore access. Existing entries survive; failures remain explicit; retries recover                                                                                                                                   |
| Maximum payloads and real Cron     | Run two concurrent authorized stores with 4 MiB values and 64 MiB blobs; verify their digests. Expire a fixture and observe scheduled D1/R2 deletion and accounting release                                                                                                             |
| Upload interruption                | Disconnect a real authorized multipart request after its first R2 part. Verify unchanged entries, retained reservation, upload abortion, and eventual byte release                                                                                                                      |
| Lease/token expiry and policy race | Delay a staging upload across expiry or change policy before publication. No entry changes; old data remains readable                                                                                                                                                                   |
| Real hostile workflow identities   | Use controlled fork, tag, PR, merge queue, `pull_request_target`, and `workflow_run` jobs against a namespace with pull request uploads off. All writes fail; public reads still work                                                                                                   |
| Retention and lifecycle            | Observe expiry after disuse, a use recorded after a day that keeps an entry, the grace period of dropped objects, unfinished multipart abortion, and the deletion of objects at their age limit with the repair of the entries and blobs that named them, over actual retention windows |
| Migration and rollback             | Upgrade a populated staging database, verify its policy rows, and restore a compatible previous Worker version. Never roll code back across an incompatible schema change                                                                                                               |
| Partial restore                    | Restore D1 without deleted R2 data. Fetches leave out entries with missing values and delete their rows; missing blobs get `404`; withdraw or replace the namespace before reuse                                                                                                        |
| Purge                              | Purge a staging namespace and enable it again. Its earlier data stays `404`, a new store is served, and Cron removes the purged rows and objects after ten minutes                                                                                                                      |
| Teardown                           | Tear down a disposable deployment that holds objects. R2 refuses to delete the bucket until its lifecycle rule emptied it, within about two days; a repeat then deletes it                                                                                                              |
| Load and CPU                       | Measure deployed CPU, memory, D1 rows/latency, R2 operations, and cleanup lag under sustained concurrency. Compare observed costs with configured budgets                                                                                                                               |

These are explicit release exercises, not claims that maximum payloads, real Cron, fault injection, or multi-day lifecycle behavior ran in the staging smoke workflow. Workers Free support still needs provider CPU measurements within its limits.

References: [GitHub repository secrets](https://docs.github.com/en/actions/how-tos/write-workflows/choose-what-workflows-do/use-secrets#creating-secrets-for-a-repository), [Cloudflare GitHub Actions deployment](https://developers.cloudflare.com/workers/ci-cd/external-cicd/github-actions/), [workflow concurrency](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency), [GitHub OIDC claims](https://docs.github.com/en/actions/reference/security/oidc), and [secure workflow use](https://docs.github.com/en/actions/reference/security/secure-use).
