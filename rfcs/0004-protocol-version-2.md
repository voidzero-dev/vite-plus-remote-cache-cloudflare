# RFC: Protocol version 2

Status: Draft design.

Updated: 2026-12-18. This RFC is the server's half of the shared cache RFC ([vite-task#1115](https://github.com/voidzero-dev/vite-task/pull/1115)), which defines the client, the keys and the HTTP API. It says how this Worker, its D1 schema, its R2 bucket and its operator implement that API. It replaces the fetch, store, retention and cleanup design of [RFC 0001](0001-remote-cache.md) and [RFC 0003](0003-several-entries-per-key.md). RFC 0001's token verification, public reads, limits on request sizes and operator model stay. Where the two documents differ on the API, the shared cache RFC wins and this one is out of date.

## 1. Motivation

The shared cache RFC moves three things into the client that this server did or planned to do:

- **Lineage sits in the key.** A run writes keys that end in its branch, and reads the keys of its branch, its base and the default branch. The server sees opaque bytes and knows no branch or pull request. Per pull request scopes on the server ([#16](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/issues/16)) are no longer needed.
- **Fallback lookups are gone.** No request carries `secondary_key`, and the server keeps no associations.
- **The client names blobs.** It names an archive by the SHA-256 of its bytes, so one archive is one blob whichever keys' entries name it.

That client needs four things from a server, and this RFC supplies them:

- a fetch that reads several keys, since one lookup reads a record under each lineage
- blobs kept apart from entries, under the names stores give them, so a store can name a blob without uploading it
- stores from pushes to any branch, and from pull requests whatever their base
- records that leave when nobody reads them, in place of records that leave by age

## 2. Changes

| Area             | RFC 0001 and RFC 0003                                  | This RFC                                                           |
| ---------------- | ------------------------------------------------------ | ------------------------------------------------------------------ |
| Fetch request    | `{ key, secondary_key }`                               | `{ keys: [bytes] }`, up to 64 read                                 |
| Fetch response   | `{ kind: "exact", entries }` or `{ kind: "fallback" }` | `{ results: [{ key, entries: [{ value, blob }] }] }`               |
| Store metadata   | `{ key, secondary_key, value }`                        | `{ key, value, blob? }`                                            |
| Store response   | `{ blob_id }`                                          | `{}`                                                               |
| Blob             | one per entry, named by the server                     | named by the store, shared by every entry that names it            |
| Key limit        | 16 KiB                                                 | 1 KiB                                                              |
| Protocol header  | none                                                   | `VP-Remote-Cache-Protocol: 2` on every request and response        |
| Unknown fields   | refused                                                | ignored                                                            |
| Version 1 client | served                                                 | refused with `400` and a message                                   |
| Writers          | pushes to the registered branch; pull requests opt in  | pushes to any branch; pull requests opt in, whatever their base    |
| Expiry           | the retention after the store                          | the retention after the last use                                   |
| A full namespace | refuses stores with `503`                              | drops its least recently used entries                              |
| Entries per key  | the newest N                                           | the N most recently used                                           |
| Associations     | one per secondary key                                  | removed                                                            |
| R2 lifecycle     | deletes every object by age                            | aborts unfinished multipart uploads, and deletes version 1 objects |
| Data             |                                                        | cleared; no data migration                                         |

## 3. HTTP API

The endpoint is `https://<host>/projects/<namespace>`, as before.

```text
POST {endpoint}/fetch     application/cbor   { keys: [bytes] }
  200   { results: [{ key: bytes, entries: [{ value: bytes, blob: string | null }] }] }
  404   no key read holds an entry

POST {endpoint}/store     multipart/form-data: metadata { key: bytes, value: bytes, blob?: string }, optional blob part
  200   {}
  403   the write policy refuses the writer
  404   `blob` named without bytes, and the namespace holds no such blob

GET  {endpoint}/blob/{blob}
  200   raw bytes
  404   gone or unknown
```

### Fetch

- **`keys`** holds one key or more, the ones the client wants most first. The Worker reads the first 64 distinct keys. It checks the rest for type and size and reads none of them.
- **`results`** has one item per key that holds live entries, in the order of `keys`. A key's entries come newest first, at most `entries_per_key` of them. A key without entries has no item.
- **One statement reads every key,** so the answer comes from one SQLite snapshot. A statement that fails is a `503` for the whole request.
- **The answer has a budget:** 8 MiB of values and 128 entries. The Worker knows each value's size from its row. It adds keys in order and stops before a key whose entries would take the answer past either bound. The first key that holds entries is always answered, whatever its size. A key left out has no item, and the answer doesn't say where the Worker stopped.
- **A value object that is missing, resized or unreadable fails the whole fetch with `503`,** as in RFC 0001. The Worker checks every object before it sends the status.
- **The response streams.** The Worker writes the CBOR framing itself and copies each value from R2, so its memory doesn't grow with the answer. `Content-Length` is exact.
- **A fetch needs no token** and no `getScope` round trip: the statement that reads the entries also checks that the namespace and the deployment are enabled.

### Store

The two parts and their order rules are RFC 0001's. The metadata gains an optional `blob`, a name:

| `blob` | Blob part | Result                                                                                        |
| ------ | --------- | --------------------------------------------------------------------------------------------- |
| name   | bytes     | The bytes are stored under the name and replace what the name held. The entry names the blob. |
| name   | none      | The entry names a blob the namespace holds. `404` when it holds none.                         |
| absent | none      | An entry without a blob.                                                                      |
| absent | bytes     | `400`.                                                                                        |

- **A name** matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`: what a URL path segment carries without escaping. The client's names are `sha256-` and 64 hex digits. The Worker doesn't hash the bytes or compare them with the name. The client checks each download against the hash its result records.
- **A name belongs to one namespace.** Two namespaces that store the same archive hold it twice.
- **A store adds an entry.** It never replaces the key's other entries. Concurrent stores to one key are all kept, within N.
- **The answer is an empty CBOR map.** A later version can add fields to it.

### Blob

`GET /blob/{blob}` looks the name up in the namespace and streams the object. It needs no token. A name that no entry names any more answers `404`, and so does a blob whose R2 object is missing.

### Protocol version

Every response carries `VP-Remote-Cache-Protocol: 2`, errors and `404`s for unknown routes included.

**The server refuses version 1 clients.** A request to a known route that carries no `VP-Remote-Cache-Protocol` header, or a value below 2, or a value that isn't a positive integer, gets:

```text
400
VP-Remote-Cache-Protocol: 2
Content-Type: application/json

{"error":"This remote cache speaks protocol version 2. Upgrade Vite+ to a version that supports it."}
```

- **Why refuse.** The shared cache RFC leaves this choice to each server. Serving version 1 would keep the old fetch and store shapes, the 16 KiB keys and server-named blobs alive beside the new ones, for clients whose keys no version 2 client reads. A version 1 client treats the `400` as a failed read, runs its tasks and stores nothing.
- **A client that states a later version is served.** It reads the answer by version 2's rules, as the shared cache RFC says.
- **The header grants nothing.** The client sets it, so the Worker uses it only to pick this answer. Who may read or store never depends on it.
- **The Worker ignores request fields it doesn't know,** in a fetch and in a store's metadata, nested up to 16 levels. A duplicate of a field it does know is still `400`.

### Errors

Other errors keep RFC 0001's plain text bodies and codes. `503` carries `Retry-After: 60` and names its cause in parentheses. Two causes are new: `capacity` and `publication_guard` (section 6).

## 4. Write policy

Token verification is RFC 0001's: the fixed issuer and JWKS, the audience equal to the endpoint, the repository and owner IDs of the namespace, a public repository, and the time claims. The event then decides:

| Token                                                              | Result                                         |
| ------------------------------------------------------------------ | ---------------------------------------------- |
| `push`, `ref_type` `branch`, `ref` under `refs/heads/`             | stores                                         |
| `pull_request`, `ref` `refs/pull/<number>/merge`                   | stores where the namespace has `pull_requests` |
| `pull_request_target`, `workflow_run`, `merge_group`               | `403`                                          |
| `schedule`, `workflow_dispatch`, any other event, any run on a tag | `403`                                          |

- **No branch is registered.** The `scopes.branch` column and the check against it are gone. A push to a release branch or a feature branch stores.
- **A pull request's base doesn't matter.** A stacked pull request stores. The token's `base_ref` and `head_ref` are logged and not checked.
- **Pull request uploads stay off by default.** A pull request's job runs unreviewed code with a token that can store under any key, the default branch's included. The shared cache RFC's security model trusts every writer, so a repository that doesn't trust its pull requests' jobs keeps the switch off. An operator turns it on with `--pull-requests on`.
- **The policy decides who stores, never under which key.** The Worker doesn't parse a key or compare its branch with the token's `ref`.
- **Merge queue runs don't store.** GitHub signs their token with `event_name` `merge_group`. A workflow that also runs on `push` for a `gh-readonly-queue/*` branch gets a `push` token for a branch, and that store passes (section 14).
- **A policy change stops uploads in flight,** as before: `policy_version` is checked when a store reserves and again when it publishes.

## 5. Storage

Migration `0004_protocol_version_2` drops `generations`, `entries`, `associations` and `maintenance`, and creates four tables.

```sql
CREATE TABLE uploads (
  upload_id TEXT PRIMARY KEY,
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  state TEXT NOT NULL DEFAULT 'uploading' CHECK (state IN ('uploading', 'published')),
  policy_version INTEGER NOT NULL,
  token_exp INTEGER NOT NULL,
  lease_until INTEGER NOT NULL,
  value_object TEXT NOT NULL,
  blob_object TEXT NOT NULL,
  multipart_id TEXT,
  charged_bytes INTEGER NOT NULL CHECK (charged_bytes >= 0)
);
CREATE TABLE blobs (
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  name TEXT NOT NULL,
  object TEXT NOT NULL,
  size INTEGER NOT NULL CHECK (size >= 0),
  PRIMARY KEY (scope_id, name)
) WITHOUT ROWID;
CREATE TABLE entries (
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  key BLOB NOT NULL CHECK (typeof(key) = 'blob'),
  seq INTEGER NOT NULL,
  value_object TEXT NOT NULL,
  value_size INTEGER NOT NULL CHECK (value_size >= 0),
  blob TEXT,
  used_at INTEGER NOT NULL,
  PRIMARY KEY (scope_id, key, seq),
  FOREIGN KEY (scope_id, blob) REFERENCES blobs(scope_id, name)
) WITHOUT ROWID;
CREATE INDEX entries_used ON entries(scope_id, used_at);
CREATE INDEX entries_blob ON entries(scope_id, blob) WHERE blob IS NOT NULL;
CREATE TABLE garbage (
  delete_after INTEGER NOT NULL,
  object TEXT NOT NULL,
  PRIMARY KEY (delete_after, object)
) WITHOUT ROWID;
```

- **`uploads`** is a store in flight. Its row exists before the store writes an R2 object, so cleanup finds every object a failed store left. It replaces the `pending` state of a generation.
- **`entries`** has one row per entry. `seq` numbers a key's stores, so the newest sort first within one second. `used_at` is the time of the store, then of the last recorded use.
- **`blobs`** maps a name to the R2 object that holds its bytes. New bytes for a name are written to a new object, and the row then moves to it. A reader gets the old bytes or the new ones.
- **`garbage`** lists R2 objects that no row names any more, with the time after which Cron may delete them.

**R2 objects.** A store writes `v2_/<namespace>/<upload id>/value` and, with bytes, `v2_/<namespace>/<upload id>/blob`. Object names are never reused. A namespace's name can't contain `_`, so no object of this version sits under a prefix that a version 1 object uses (`<namespace>/`).

**Accounting lives in triggers.** `scopes.charged_bytes` is the sum of the namespace's uploads in flight, its entries' values and its blobs. `scopes.entry_count` is the number of its keys: a key's first entry counts it, and the removal of its last entry uncounts it. A blob that eight entries name is charged once.

**Every way an entry leaves runs one trigger.** `release_entry` fires after a row of `entries` is deleted. It uncharges the value, queues the value object in `garbage`, and deletes the entry's blob when no other entry names it, which queues the blob's object too. A store past N, a full namespace, expiry and a purge are all a `DELETE FROM entries`.

**The deployment keeps no counters.** Its usage is the sum over `scopes`, at most 100 rows, read when a store needs it. RFC 0001 updated a deployment row on every store.

### A store, step by step

1. **Reserve.** One batch inserts the `uploads` row, charged with the request's `Content-Length` (the store limit when the request has none), if the policy still holds and the bytes fit the namespace and the deployment. When they don't fit, section 6 makes room.
2. **Write.** The value goes to R2 with one `put`. A blob goes with one `put`, or with a multipart upload in 5 MiB parts whose ID is recorded in the row first.
3. **Publish.** One batch, which D1 runs as one transaction:
   - mark the upload `published`, if its lease and token are still valid, the policy version is the one it reserved under, and, for a store that names a blob without bytes, the namespace holds the blob
   - with bytes, insert the blob's row or move it to the new object
   - insert the entry with the key's next `seq`
   - delete the key's entries beyond its `entries_per_key` most recently used
   - delete the upload, which releases the reservation
4. **A guard that fails changes nothing:** every later statement in the batch depends on the `published` state. The store answers `404` when the named blob is missing and `503 (publication_guard)` otherwise.
5. **A store that fails** ends its lease. Cron removes its row and its objects after the grace period.

A store that names a blob without bytes checks the blob and inserts its entry in the same transaction that a drop would delete the blob in. It either keeps the blob alive or gets `404`.

## 6. Dropping records

| Rule              | This server                                                                                  |
| ----------------- | -------------------------------------------------------------------------------------------- |
| A use             | A fetch that returns the entry                                                               |
| Recording a use   | When the recorded time is a day old, after the response is sent                              |
| Expiry            | `retention_seconds` after the last use, 7 days by default                                    |
| Entries per key   | `entries_per_key`, 8 by default, at most 16. A store keeps the key's most recently used ones |
| A full namespace  | Its least recently used entries go until the store fits. No store is refused for volume      |
| A full deployment | The namespace that holds the most gives up its least recently used entries                   |
| A blob            | Goes with the last entry that names it                                                       |
| A dropped object  | Deleted from R2 ten minutes after its record                                                 |

- **Recording a use** is one `UPDATE` in `ctx.waitUntil`, for the entries of the answer whose recorded time is a day old. An entry costs at most one write a day however many fetches return it. A namespace whose retention is under a week records a use once the recorded time is a seventh of the retention old: with a one-day retention and a one-day threshold, no fetch could renew an entry before it expired. An entry the fetch didn't return keeps its time, an expired entry of the same key included. The write skips an entry that expired or was purged after the fetch read it, and every entry of a namespace disabled since, so a late write brings nothing back. A failed write is logged and the fetch still succeeds.
- **Expiry takes effect at once.** A fetch filters on `used_at`, so an expired entry isn't returned before Cron deletes its row. `--retention-days` now means days after the last use.
- **A store never drops the entry it adds.** Within its key, its `used_at` is the newest and its `seq` breaks a tie. The eviction after a publication leaves the new entry out, since stores within one second record the same time.
- **Making room for bytes** happens before the upload. When the reservation doesn't fit, the Worker deletes the namespace's least recently used entries until the freed bytes cover the shortfall, and tries again, up to 8 rounds. A round can free less than it counted, because a blob leaves only with its last entry.
- **Making room for keys** happens after the publication, which may or may not have added a key. A namespace can hold one key more than `entry_limit` per store in flight for a moment. If this eviction fails, the store has still succeeded, and the next store evicts.
- **Eviction looks at the 512 least recently used entries** of a namespace per round, by the `entries_used` index.
- **`413`** answers a store whose request is larger than the namespace's or the deployment's byte limit. No eviction could fit it.
- **`503 (capacity)`** answers a store when uploads in flight hold the room it needs. Dropping every entry wouldn't make it fit, so the Worker drops none. It clears when the uploads finish or their leases end.
- **Deployment limits.** When the namespaces together pass the deployment's byte or key limit, the namespace that holds the most bytes in entries and blobs (or the most keys) drops entries, whichever namespace the store came from. Picking by recency across namespaces would need an index over every entry. Namespace limits that add up to less than the deployment's keep this rule from ever running.
- **The grace period** covers a fetch or a download that selected an object just before its record was dropped. The bytes are uncharged when the record goes, so a namespace's R2 usage can exceed `charged_bytes` by what was dropped in the last ten minutes plus one Cron interval.

## 7. Cleanup

Cron runs every five minutes, as before, and does three jobs. Each is safe to repeat, and a failure in one doesn't stop the others.

1. **Expire.** Delete up to `GC_BATCH_SIZE` entries unused for their namespace's retention.
2. **Remove abandoned uploads.** Take up to `GC_BATCH_SIZE` uploads whose lease ended more than ten minutes ago. Abort a recorded multipart upload, delete both objects, delete the row. An abort that fails for any reason other than "no such upload" keeps the upload and its charge for the next run.
3. **Delete objects.** Delete up to 1,000 objects of `garbage` whose time has come, in one R2 call, then their rows.

`GC_BATCH_SIZE` stays 16 on the `free` profile and 256 on `paid`. It bounds the rows a run writes: expiring an entry writes 3 rows, and 6 when its blob leaves with it.

**R2 lifecycle.** RFC 0001's rule deleted every object after the retention plus two days. An entry now lives as long as runs read it, so no rule may delete a live object by age. The operator installs:

- one rule for the whole bucket that aborts unfinished multipart uploads after one day, the backstop for an upload whose ID was never recorded
- one rule per namespace, with prefix `<namespace>/`, that deletes objects after one day. Version 1 objects sit under that prefix, and the migration deleted their records. No object of this version does.

`deployment.retention_high_water_seconds` and its triggers are gone with the rule they protected.

## 8. Limits

| Resource                     | RFC 0001 and RFC 0003 | This RFC                 |
| ---------------------------- | --------------------- | ------------------------ |
| Key                          | 16 KiB                | 1 KiB                    |
| Fetch request                | 40 KiB                | 128 KiB                  |
| Keys read by a fetch         | 1                     | 64                       |
| Values in a fetch's answer   | N × 4 MiB             | 8 MiB past the first key |
| Entries in a fetch's answer  | N                     | 128                      |
| Blob name                    |                       | 128 characters           |
| Entries expired per Cron run |                       | 16 (`paid`: 256)         |
| Objects deleted per Cron run | 16 (`paid`: 256)      | 1,000                    |

- **1 KiB keys** are the shared cache RFC's bound: a cache version, a 32-byte digest and a branch. A longer key is `413`.
- **64 keys** fit one D1 statement, which takes 100 bound parameters. A fetch body of 64 keys of 1 KiB is 66 KiB.
- **`LIMITS`** gains `answer`, the bytes of values in a fetch's answer. Like the other limits, it can be lowered and not raised.
- **Value, metadata, blob and store limits, deadlines, the upload lease and isolate admission** are unchanged.
- **The `FETCH_ENTRY_LIMIT` variable is not added.** An earlier draft capped a fetch at 40 entries on Workers Free, on the reading that a request gets 50 subrequests in all. Workers Free allows [50 subrequests to external services and 1,000 to Cloudflare services](https://developers.cloudflare.com/workers/platform/limits/#subrequests), and R2 reads are the second kind.

## 9. Operator

- **`setup` and `bind`** no longer record a default branch.
- **`policy --pull-requests on|off`** keeps its meaning and its default, off. A pull request's base no longer matters.
- **`policy --retention-days`** now counts from an entry's last use. Raising it needs no lifecycle change first.
- **`purge`** disables the namespace, marks its entries unused since the epoch and ends its uploads' leases. Cron then removes rows and objects, `GC_BATCH_SIZE` entries per run: 20,000 entries take about four days on the `free` profile and seven hours on `paid`.
- **`teardown`** does the same for every namespace and deletes the bucket once `entries`, `uploads` and `garbage` are empty.
- **`status`** reports counts of entries, blobs, uploads in flight and objects waiting for deletion.
- **`--entry-limit`** still counts keys. The shared cache RFC gives each input state of each task its own key, so a namespace holds many more keys than under RFC 0003. A limit that is too small now costs hits, where it used to refuse stores.

## 10. Rollout

- **Migration `0004_protocol_version_2`** drops the four cache tables, the association columns, `scopes.branch`, the deployment's counters and `retention_high_water_seconds`. It resets every namespace's counters to zero. Namespace registrations, limits, `entries_per_key` and the `pull_requests` switch stay as they are.
- **No data moves.** Every version 2 key carries a new cache version, so no version 2 client would read a version 1 entry.
- **`pnpm operator upgrade`** applies the migration, installs the new lifecycle rules, and deploys the Worker.
- **Between the migration and the deployment,** a few seconds, the old Worker runs on the new schema. Its statements fail and it answers `503`, which clients treat as a miss.
- **Version 1 objects** leave a day or two after the upgrade, through the per-namespace lifecycle rules.
- **Version 1 clients** get the `400` of section 3 from then on. Repositories upgrade Vite+ before or after the server: a version 2 client falls back to version 1 requests against a version 1 server.
- **No rollback past the migration.** A Worker bundle from before it can't run on the new schema.

## 11. Costs and risks

Rows written and read per operation, measured in local workerd against the schema above:

| Operation                               | D1 rows written | D1 rows read |
| --------------------------------------- | --------------- | ------------ |
| Store without a blob                    | 9               | about 50     |
| Store with a new blob                   | 12              | about 55     |
| Store that names a blob without bytes   | 10              | about 55     |
| Store that drops an entry of its key    | 12              | about 75     |
| Recording a use, per entry and day      | 2               | 12           |
| Expiring an entry, with its blob        | 3, 6            | about 25     |
| Fetch of 3 keys that returns 10 entries | 0               | 35           |

- **D1 Free allows 100,000 rows written a day.** That is about 8,000 stores a day with nothing else writing. Past the allowance every D1 query fails until the next day, fetches included.
- **Uses add writes that RFC 0003 didn't have:** two rows per entry per day it is fetched. A namespace whose runs read 20,000 distinct entries a day spends 40,000 of the 100,000.
- **A store makes 3 D1 round trips:** the namespace's policy, the reservation and the publication. A blob over 5 MiB adds one, to record its multipart upload, and a full namespace adds one per eviction round.
- **A fetch makes one D1 round trip and one R2 read per entry,** up to 128. Workers hold six connections open at a time and queue the rest.
- **Any reader keeps records alive.** Reads need no token, so a client that fetches a namespace's keys once a day stops them from expiring. The namespace's limits still bound its storage, and least recently used entries still go when it is full.
- **A failed store holds its reservation for ten minutes or more,** until Cron removes the upload. In a full namespace that room comes from live entries: a burst of failed stores of large blobs can push out entries that a successful store of the same size would also have pushed out.
- **A store without `Content-Length` reserves the whole store limit,** 72 MiB, and a full namespace drops that much to admit it. `vp run` sends the length, so this takes another client.
- **A full namespace loses hits without an error.** RFC 0001 answered `503` when a namespace was full, which an operator sees in logs. Eviction is silent. `status` shows usage against limits.
- **Writers are trusted with every key.** Section 4 and the shared cache RFC's security model say what that means. This server adds no check on a key's branch.
- **Blob names aren't verified.** A store can put any bytes under any name in its namespace. The client's hash check turns a wrong blob into a miss, and the next store replaces it.

## 12. Differences from the shared cache RFC's reference server

The shared cache RFC describes this server in its "Server changes" section. This implementation differs in four places:

- **The fetch budget.** That text stops before a key that would pass the budget "unless that key is the first". This server stops unless the answer is still empty. With the literal rule, a fetch whose first key holds nothing and whose second key holds more than the budget would answer `404` for as long as the second key holds those entries.
- **The sweep.** That text has a daily sweep for entries unused for 7 days. This server's Cron runs every five minutes with a bounded batch, and a fetch hides an expired entry at once.
- **Deleting objects.** That text deletes an entry's value object in the transaction that drops the entry. R2 has no transaction with D1, so this server queues the object and deletes it ten minutes later.
- **A full deployment.** That text has no deployment-wide limit. This server keeps RFC 0001's, with the rule of section 6.

## 13. Alternatives considered

- **Serving version 1 clients.** Section 3 says why not.
- **A fifth migration on top of `0004_partitions`.** An earlier draft of this change kept entries in partitions that the server derived from tokens. That migration was never applied to a deployment, so this RFC replaces it under the same number.
- **Deleting objects by lifecycle rule alone.** RFC 0001 could rely on age. With expiry by disuse the server must delete each object itself, and the lifecycle only backs up multipart uploads.
- **Recording every use.** One write per fetched entry per request would spend D1 Free's daily writes on reads.
- **`used_at` per key, in its own table.** It would save the writes for a key's other entries. Eviction and the per-key limit both order entries, so the time has to sit on the entry.
- **Keeping the deployment's counters.** Every store would write the deployment row, which serializes stores of all namespaces on one row. Summing at most 100 namespace rows on the stores that need it costs reads and no writes.
- **Evicting across namespaces by recency.** It needs an index on `used_at` alone, which every use and every store would update.
- **A budget share for pull requests.** The shared cache RFC rejects it: least recently used entries go first, and the default branch's runs keep reading theirs.
- **Content-addressed blobs that the server verifies.** The Worker would hash up to 64 MiB per store within its CPU allowance. The client checks each download instead.

## 14. Open questions

- **The default `entry_limit`.** It is 20,000 keys per namespace. The shared cache RFC expects operators to raise it, and nobody has measured how many keys a repository holds under the new client.
- **Whether `capacity` should be `413`.** It is `503` so that the client retries once the uploads in flight finish.
- **Whether to keep the per-namespace lifecycle rules** after the version 1 objects are gone. They delete nothing from then on.
- **Pushes to merge queue branches.** A workflow that runs on `push` without a branch filter also runs for `gh-readonly-queue/*` branches, and its token passes the policy. Its client writes under a lineage nobody reads, so the cost is storage until the entries go unused. Refusing those refs would be the server's one rule about a branch name.
