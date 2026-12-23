# RFC: Protocol version 2

Status: Draft design.

Updated: 2026-12-23. This RFC is the server's half of the shared cache RFC ([vite-task#1115](https://github.com/voidzero-dev/vite-task/pull/1115)), which defines the client, the keys and the HTTP API. It says how this Worker, its D1 schema, its R2 bucket and its operator implement that API. It replaces the fetch, store, retention and cleanup design of [RFC 0001](0001-remote-cache.md) and [RFC 0003](0003-several-entries-per-key.md). RFC 0001's token verification, public reads and operator model stay. Where the shared cache RFC and this one differ on the API, the shared cache RFC wins and this one is out of date, except where section 12 says that this server differs on purpose. The largest of those differences is the write requests. That draft stores an entry and its blob in one `multipart/form-data` request, and this server takes a blob's bytes and an entry's value in a request each (section 3). Section 12 says what that asks of the shared cache RFC.

## 1. Motivation

The shared cache RFC moves three things into the client that this server did or planned to do:

- **Lineage sits in the key.** A run writes keys that end in its branch, and reads the keys of its branch, its base and the default branch. The server sees opaque bytes and knows no branch or pull request. It has no scope per pull request ([#16](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/issues/16)): the client's keys keep pull requests apart, and the server doesn't check that a writer uses its own branch's keys (section 4).
- **Fallback lookups are gone.** No request carries `secondary_key`, and the server keeps no associations.
- **The client names blobs.** It names an archive by the SHA-256 of its bytes, so one archive is one blob whichever keys' entries name it.

That client needs four things from a server, and this RFC supplies them:

- a fetch that reads several keys, since one lookup reads a record under each lineage
- blobs kept apart from entries, under the names the client gives them, so a store can name a blob without uploading it
- stores from pushes to any branch, and from pull requests whatever their base
- records that leave when nobody reads them, in place of records that leave a fixed time after their store

## 2. Changes

| Area             | RFC 0001 and RFC 0003                                                                            | This RFC                                                                                                                                                                                        |
| ---------------- | ------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Fetch request    | `{ key, secondary_key }`                                                                         | `{ keys: [bytes] }`, up to 64 read                                                                                                                                                              |
| Fetch response   | `{ kind: "exact", entries }` or `{ kind: "fallback" }`                                           | `{ results: [{ key, entries: [{ value, blob }] }] }`                                                                                                                                            |
| Store request    | `multipart/form-data`: a metadata part `{ key, secondary_key, value }` and an optional blob part | the value as the body; the key and the blob's name in headers                                                                                                                                   |
| Store response   | `{ blob_id }`                                                                                    | `{}`                                                                                                                                                                                            |
| Blob             | one per entry, named by the server                                                               | named by the client, shared by every entry that names it                                                                                                                                        |
| Blob bytes       | a part of the store's body                                                                       | `PUT /blob/{name}`, a request of its own before the store                                                                                                                                       |
| Key limit        | 16 KiB                                                                                           | 1 KiB                                                                                                                                                                                           |
| Protocol header  | none                                                                                             | `VP-Remote-Cache-Protocol: 2` on every request and response                                                                                                                                     |
| Unknown fields   | refused                                                                                          | ignored                                                                                                                                                                                         |
| Version 1 client | served                                                                                           | refused with `400` and a message                                                                                                                                                                |
| Writers          | pushes to the registered branch; pull requests opt in                                            | pushes to any branch but a merge queue's; pull requests opt in, whatever their base                                                                                                             |
| Expiry           | the retention after the store                                                                    | the retention after the last use at least, a retention and a half after the last recorded one                                                                                                   |
| A full namespace | refuses stores with `503`                                                                        | drops its least recently used entries                                                                                                                                                           |
| Entries per key  | the newest N                                                                                     | the N most recently used                                                                                                                                                                        |
| `entry_limit`    | counts keys                                                                                      | counts entries                                                                                                                                                                                  |
| A lost value     | fails the fetch with `503`                                                                       | the entry is left out and removed                                                                                                                                                               |
| No length        | a store reserves the store limit                                                                 | `411`, for a store and for an upload                                                                                                                                                            |
| Reservation      | every store reserves its request's length                                                        | an upload reserves its blob's length; a store reserves nothing unless `LIMITS.unreserved` is lowered                                                                                            |
| Write bodies     | read and copied by the Worker's JS                                                               | handed to R2 by the runtime; JS reads no byte of them                                                                                                                                           |
| Blob write       | a buffered `put`, or a multipart upload in 5 MiB parts                                           | one `put` of the request's body, at any size                                                                                                                                                    |
| Reads            | unlimited since November 2026                                                                    | 6,000 keys a minute per address, unless a token of the repository                                                                                                                               |
| Writes at once   | 2 stores per isolate                                                                             | 32 stores and uploads per isolate                                                                                                                                                               |
| Associations     | one per secondary key                                                                            | removed                                                                                                                                                                                         |
| R2 lifecycle     | deletes every object at the retention plus two days                                              | deletes an object at 90 days, or later for a retention of 59 days or more, also when the database no longer names its namespace; aborts unfinished multipart uploads; deletes version 1 objects |
| Data             |                                                                                                  | cleared; no data migration                                                                                                                                                                      |

## 3. HTTP API

The endpoint is `https://<host>/projects/<namespace>`, as before.

```text
POST {endpoint}/fetch     application/cbor   { keys: [bytes] }
  200   { results: [{ key: bytes, entries: [{ value: bytes, blob: string | null }] }] }
  404   no key read holds an entry
  429   the address is past its limit on reads without a token

PUT  {endpoint}/blob/{blob}     application/octet-stream   the blob's bytes
  200   {}
  403   the write policy refuses the writer
  411   no Content-Length
  413   longer than the blob limit, or than a byte limit

POST {endpoint}/store     application/octet-stream   the value's bytes
        VP-Remote-Cache-Key    the key, as base64url without padding
        VP-Remote-Cache-Blob   the name of the entry's blob, optional
  200   {}
  403   the write policy refuses the writer
  404   a blob named, and the namespace neither holds it nor has bytes waiting for it
  411   no Content-Length
  413   a value over the value limit, or an entry longer than a byte limit

GET  {endpoint}/blob/{blob}
  200   raw bytes
  404   gone or unknown
  429   the address is past its limit on reads without a token
```

The body of a write is one payload: a blob's bytes, or a value's bytes. The Worker passes the request's body to R2, the runtime copies it, and no JS reads a byte of it. A Worker's CPU time follows the bytes that pass through its JS (section 11), and Workers Free allows 10 ms a request. A store with a new blob is therefore two requests: the upload, then the store. Section 13 says why one request doesn't carry both.

### Fetch

- **`keys`** holds one key or more, the ones the client wants most first. The Worker reads the first 64 distinct keys. It checks the rest for type and size and reads none of them.
- **`results`** has one item per key that holds live entries, in the order of `keys`. A key's entries come newest first, at most `entries_per_key` of them. A key without entries has no item.
- **One statement reads the keys,** so the answer comes from one SQLite snapshot. It reads them in the request's order and stops after 129 rows, one more than an answer holds: the row that shows that the next key doesn't fit. It reads one row for each entry it returns, two more for each key that holds any, and one for a key that holds none: 259 rows at most, and the expired rows of those keys that Cron hasn't removed. The Worker sorts a key's entries: sorting in SQLite reads a row more per entry, and reads every row before the limit applies. A statement that fails is a `503` for the whole request.
- **SQLite compares a key's bytes, and D1 gets them as hex text.** The Worker turns each key into hex once, to tell the distinct keys apart, and binds that text. `unhex` in the statement turns it back into bytes, so empty and non-UTF-8 keys stay apart. RFC 0001 bound a key as a BLOB, and a store and cleanup still do. In local workerd a fetch of 64 keys that hold nothing takes less CPU with text (section 13).
- **The answer has a budget:** 8 MiB of values and 128 entries. The Worker knows each value's size from its row. It adds keys in order and stops before a key whose entries would take the answer past either bound. The first key that holds entries is always answered, whatever its size. A key left out has no item, and the answer doesn't say where the Worker stopped.
- **A key can hold more rows than it answers with,** after its namespace lowered `entries_per_key`, until a store trims the key or the surplus expires. The 129 rows count every row, so a fetch of such keys can answer fewer keys than its budget allows. A key it left out answers a fetch that names it first.
- **An entry whose value object R2 no longer holds is left out,** like one that expired. The Worker reads every object before it sends the status. It answers with the other entries and keys, `404` when none is left, and deletes the entry's row after the response. RFC 0001 failed the whole fetch with `503`, and every fetch that named the key kept failing until the entry expired.
- **An object of another size, or a read that fails, is `503` for the whole fetch.** The first is a fault to look at, and the second may pass on a retry.
- **The response streams.** The Worker writes the CBOR framing itself. The runtime pipes a value longer than 64 KiB from R2 to the response, so no chunk of it passes through JS. The Worker reads a value of at most 64 KiB whole and writes it with the framing around it: a pipe per object costs more CPU than the copy of a few KiB. The values it reads whole are at most 8 MiB together, the answer's budget. `Content-Length` is exact.
- **A fetch needs no token** and no `getScope` round trip: the statement that reads the entries also checks that the namespace and the deployment are enabled. A fetch that carries a token of the repository is outside the [read limit](#read-limit).

### Upload

`PUT /blob/{blob}` uploads a blob's bytes under a name, ahead of the store that names the blob.

- **The body is the blob's bytes,** with `Content-Type: application/octet-stream` and a `Content-Length` of at most 64 MiB. Another content type is `400`, no length is `411`, and a longer body is `413`.
- **An upload needs the token that a store needs,** and the write policy of section 4 applies to it: `401` and `403` as for a store.
- **An upload reserves its length under its name,** whatever its size: a row in `uploads`, written before its object (section 5). It is the one row an upload writes. An upload gets `413` when it is larger than a byte limit and `503 (capacity)` when the room it needs is reserved (section 6).
- **The bytes wait under the name** once R2 holds them, for what is left of 15 minutes from the reservation, the start of the upload. The next store that names the blob takes them. Until then no request reads them: `GET /blob/{blob}` answers with the bytes the name held before, or `404`.
- **No statement runs after the `put`,** so nothing refuses an upload at its end: an upload has no `503 (publication_guard)`. An upload whose namespace changed its policy or was purged while the bytes arrived answers `200`, and no store takes its bytes.
- **Bytes that no store takes leave with the upload's row.** Cron deletes the object and the row ten minutes after the 15 minutes ended (section 7). The upload keeps its reservation until a store takes the bytes or Cron removes them.
- **A second upload for a name waits beside the first.** A store takes the upload that reserved last among those whose bytes R2 holds. The order is the row's `seq` (section 5) and not a time, since two uploads can reserve within one second and a clock can step back. The name's uploads that reserved before the one taken end their leases with that publication, and Cron removes them. An upload that reserved later and is still on its way keeps its lease: a later store takes its bytes, and the name moves to them.
- **The answer is an empty CBOR map.**

### Store

`POST /store` stores an entry. The body is the entry's value, and two headers state the key and the name of the entry's blob:

| `VP-Remote-Cache-Blob` | The namespace                                                   | Result                                                                                     |
| ---------------------- | --------------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| name                   | has bytes that one of the name's 32 newest uploads left waiting | The entry names the blob. The newest waiting bytes take the name and replace what it held. |
| name                   | holds the blob, and no bytes wait under it                      | The entry names the blob the namespace holds.                                              |
| name                   | neither                                                         | `404`, before the store writes its value.                                                  |
| absent                 |                                                                 | An entry without a blob.                                                                   |

- **The body is the value's bytes,** with `Content-Type: application/octet-stream` and at most 4 MiB. Another content type is `400`, and a longer body is `413`.
- **`VP-Remote-Cache-Key` is the key,** as base64url without padding, in its canonical spelling. A header that is missing or empty, holds other characters or isn't canonical is `400`, so a store's key has one byte at least. A key over 1 KiB is `413`.
- **`VP-Remote-Cache-Blob` is the name of the entry's blob,** and optional. A name that doesn't match the pattern below is `400`.
- **A write states its length.** A store or an upload without `Content-Length` gets `411`. R2 takes a stream only with its length, and the length is what an upload reserves (section 5). RFC 0001 reserved the whole store limit, 72 MiB, for a request without one: a full namespace dropped that much to admit it. Cloudflare's edge states a missing length, at least for short bodies: in six CI runs on Cloudflare the deployed suite sent a store and an upload of a few dozen bytes without one, and both got `200`. Its documentation doesn't say so, and nobody has tried longer bodies. The rule guards what the edge passes on without a length, and requests that reach the Worker another way.
- **The Worker checks a write's headers before it reads a row or a token.** A write whose content type, length, key or blob name is wrong costs no D1 query.
- **The query that reads the namespace's policy also reads what the namespace has for the named blob:** whether it holds the blob, and the name's uploads whose leases run, newest first and 32 at most. An upload's row carries the name from its reservation, so a row doesn't say that the bytes arrived. R2 does: it keeps no object of a `put` that ends early. The store asks R2 for each listed upload's object with a `head`, one after the other in that order, and takes the first that exists at the reserved length.
- **A store finds its own upload behind up to 31 newer ones.** Jobs that build one archive at the same time upload it under one name. The list is as long as an isolate's writes at once (section 8). Beside 32 newer uploads that are all still on their way, a store gets `404` although its own bytes arrived, and the client uploads them again.
- **A store costs one R2 `put`, and one `head` for each upload it looks at:** 2 operations for a store that follows its upload, 11 when nine newer uploads of the name are still on their way, and 1 when the name has no upload.
- **A store that names a blob the namespace has no bytes for gets `404` before it writes its value.** It costs 4 rows read, and one `head` when the name's only upload is still in flight, measured with no other row in `uploads`. It writes no row and no object, whatever its value's size. A blob that leaves between that query and the publication is still `404`, after the store wrote its value (section 5).
- **A store takes the newest bytes that wait under the name.** Its publication moves the name to the upload's object, charges the namespace the difference in size, deletes the upload's row and ends the leases of the name's uploads that reserved before it, in the transaction that adds the entry. The object the name held before is deleted ten minutes later.
- **A name** matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`: what a URL path segment carries without escaping. The client's names are `sha256-` and 64 hex digits. The Worker doesn't hash the bytes or compare them with the name. The client checks each download against the hash its result records.
- **A name belongs to one namespace.** Two namespaces that store the same archive hold it twice.
- **A store reserves nothing by default.** Its value, 4 MiB at most, is outside the byte limits until its entry exists, and the eviction after its publication makes the namespace fit again (section 6). A store that fails deletes its own object (section 5). A deployment that lowers `LIMITS.unreserved` makes a store of a longer value reserve its length first (section 8). If such a store names a blob, it reserves without making room (section 6).
- **A store whose entry is longer than a byte limit gets `413` before it writes anything.** The entry's length is the value's `Content-Length` plus the length of the blob it names: the waiting upload it would take, or else the blob the namespace holds under the name. When that sum is greater than the namespace's `byte_limit` or the deployment's, the store answers `413` from the query that read its policy: one D1 query, 2 rows read for a store without a blob, no written row and no R2 write. For a named blob the `head` of a waiting upload comes first, and the `404` of a missing blob takes precedence. No entry that leaves makes room for such an entry. The publication compares the lengths again (section 5). While the value arrives, an operator can lower a limit, or the waiting upload's lease can end and leave the store a longer blob that the name holds. A store whose entry no longer fits then gets `413` after it wrote its value, and its publication drops no entry.
- **A store adds an entry.** It never replaces the key's other entries. Concurrent stores to one key are all kept, within N.
- **The answer is an empty CBOR map.** A later version can add fields to it.

### Blob

`GET /blob/{blob}` looks the name up in the namespace and streams the object. It needs no token. A name that no entry names any more answers `404`, and so does a blob whose R2 object is missing. The row of such a blob goes after the response (section 6). A download never reads bytes that wait for a store.

### Read limit

Reads need no token, and one fetch can read 259 D1 rows and 128 R2 objects. RFC 0001 asked for a limit on public reads. The server had one on reads and one on stores until November 2026, and dropped both when a cold CI run sent more stores than its limit allowed. This version counts the reads that don't say where they come from, and leaves CI's alone.

The limit bounds what one address reads. That matters most on Workers Paid, where reads are billed and nothing else stops a reader. It doesn't keep a deployment on the Free plans available: a sender with several addresses, or one that sends 100,000 requests of any kind, still spends a day's allowance (section 11).

- **A read with a token of the namespace's repository is not counted.** A fetch or a blob download may carry `Authorization: Bearer <token>`, the GitHub OIDC token that a store carries. The Worker checks GitHub's signature, the time claims, the audience (the namespace's endpoint) and the repository and owner IDs. The write policy doesn't apply: a run of any event on any ref reads, whether or not the namespace takes its stores.
- **The repository IDs carry the check.** A workflow chooses its token's audience, so a run in any repository can ask GitHub for a token with this endpoint in it.
- **Every other read is anonymous:** one without a token, one whose token fails a check, and one whose token can't be verified because GitHub's keys are out of reach. It is served and counted. A read never answers `401` or `403`.
- **Anonymous reads are counted per namespace and address,** 6,000 keys a minute by default. A fetch counts as the keys it names, up to the 64 that the Worker reads, and a blob download counts as 1. The address is `CF-Connecting-IP`. An IPv6 address counts as its /64 network, since one host can send from any address of its network.
- **Past the limit a read is `429`** with `Retry-After: 60`, before it reads a row. A client treats it as a miss and runs the task.
- **The count is the Workers [rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/)'s,** named `READS`, with a read's keys as its `delta`. It writes and reads no D1 row. Cloudflare counts in each of its locations and approximately: a read that takes the count past the limit is still served, a refused one adds nothing, and reads can pass the limit while the count spreads between isolates. A limiter that fails admits the read.
- **A deployment without the binding** counts nothing and verifies no token on reads.
- **The request log says how a read passed:** `reader` is `token` or `anonymous`, and a refused read has the outcome `read_limit`. The share of anonymous reads tells an operator what a lower limit would cost.
- **An isolate remembers** up to 256 verified tokens until they expire, and a namespace's endpoint and repository for ten minutes. The first read with a run's token in an isolate costs one D1 query of 2 rows, and later ones cost none.
- **Developers' machines and pull requests from forks are anonymous.** GitHub gives a fork's job no token. A lookup of the shared cache RFC names up to 3 keys per candidate selector, about 30 with 8 candidates, so 6,000 keys a minute serve 200 such lookups a minute from one address. A larger cold run takes misses for the rest of the minute.
- **`vp run` has to send its token on reads** for its CI to be outside the limit. The shared cache RFC's client sends a token on stores only (section 12).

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
- **The Worker ignores what it doesn't know:** the fields of a fetch's body, nested up to 16 levels, and the headers of a store or an upload. A duplicate of a field it does know is still `400`.

### Errors

Other errors keep RFC 0001's plain text bodies and codes. `411` is new, with the body `Length required`. `429`, which RFC 0001 allows, has the body `Too many requests` and `Retry-After: 60`. `503` carries `Retry-After: 60` and names its cause in parentheses. One cause is new: `capacity` (section 6). A write whose `put` fails is `503 (unavailable)`, whether R2 failed or the body ended before its stated length: the Worker can't tell the two apart, and the client sends the request again in both cases. A fetch whose body ends early is `503 (unavailable)` too, and one whose body takes more than 5 seconds to arrive is `503 (deadline)` (section 8).

## 4. Write policy

Token verification is RFC 0001's: the fixed issuer and JWKS, the audience equal to the endpoint, the repository and owner IDs of the namespace, a public repository, and the time claims. The event then decides, for a store and for an upload alike:

| Token                                                              | Result                                                  |
| ------------------------------------------------------------------ | ------------------------------------------------------- |
| `push`, `ref_type` `branch`, `ref` under `refs/heads/`             | stores, and `403` under `refs/heads/gh-readonly-queue/` |
| `pull_request`, `ref` `refs/pull/<number>/merge`                   | stores where the namespace has `pull_requests`          |
| `pull_request_target`, `workflow_run`, `merge_group`               | `403`                                                   |
| `schedule`, `workflow_dispatch`, any other event, any run on a tag | `403`                                                   |

- **No branch is registered.** The `scopes.branch` column and the check against it are gone. A push to a release branch or a feature branch stores.
- **A pull request's base doesn't matter.** A stacked pull request stores. The token's `base_ref` and `head_ref` are logged and not checked.
- **Pull request uploads stay off by default.** A pull request's job runs unreviewed code with a token that can store under any key, the default branch's included. The shared cache RFC's security model trusts every writer, so a repository that doesn't trust its pull requests' jobs keeps the switch off. An operator turns it on with `--pull-requests on`.
- **The switch picks an event, and a push to any branch stores either way.** A push runs the workflow file of the pushed commit, and that job's token passes the policy. A Renovate or Dependabot branch whose workflow runs on `push` executes a new dependency's install script with a token that stores under any key. RFC 0001 admitted the registered branch only. The shared cache RFC requires that pushes to any branch can store, so a repository that wants only reviewed code to store limits the storing job itself, with `on.push.branches` or a job `if`. Section 14 has a stricter mode that a namespace could opt into.
- **The policy decides who stores, never under which key.** The Worker doesn't parse a key or compare its branch with the token's `ref`.
- **Merge queue runs don't store,** whichever event starts them. GitHub signs `event_name` `merge_group` for a workflow that runs on that event. A workflow that runs on `push` with no branch filter runs for the queue's branch too, `gh-readonly-queue/<base>/pr-<number>-<commit>`, and its token is a push to a branch. Its client would store under that branch's name, which exists for one merge group and whose keys no run reads: 5 written rows for an entry without a blob, from its store to its expiry, and 12 with one. The policy refuses a `push` whose `ref` starts with `refs/heads/gh-readonly-queue/`. That is its one rule about a branch's name, and it follows GitHub's naming: a queue branch under another prefix would store again. The shared cache RFC's client stops storing for the run after the `403`, so a refused run costs one request and 2 rows read, or 4 when the request is a store that names a blob.
- **A policy change stops writes in flight,** as before: `policy_version` is checked when a store or an upload reserves and when a store publishes. An upload that reserved before the change still answers `200`, and its bytes are not taken: a store that names them gets `404`, unless the namespace holds the blob.

## 5. Storage

Migration `0004_protocol_version_2` drops `generations`, `entries`, `associations` and `maintenance`, adds `scopes.purged_at` and `deployment.near_limit_at`, and creates five tables.

### Tables

The diagram shows the tables, their keys and the columns that tie them together. `PK` marks primary-key columns, and several marked columns form one composite key. A solid line is a declared foreign key. A dashed line is a reference by value that the store and the triggers keep. The five columns marked "R2 object" hold object names: the next diagram follows them into the bucket.

```mermaid
erDiagram
    deployment ||..o{ scopes : "bounds the sum of"
    scopes ||--o{ uploads : "reserves room for"
    scopes ||--o{ entries : "holds"
    scopes ||--o{ blobs : "holds"
    blobs |o..|{ entries : "is named by"

    deployment {
        INTEGER id PK
        INTEGER byte_limit
        INTEGER entry_limit
        INTEGER near_limit_at
    }
    scopes {
        TEXT scope_id PK
        INTEGER retention_seconds
        INTEGER entries_per_key
        INTEGER byte_limit
        INTEGER entry_limit
        INTEGER charged_bytes
        INTEGER entry_count
        INTEGER purged_at
    }
    uploads {
        TEXT upload_id PK
        TEXT scope_id FK
        INTEGER seq "order of the reservations"
        INTEGER lease_until
        INTEGER charged_bytes "the body's length"
        TEXT value_object "R2 object"
        TEXT blob_object "R2 object"
        TEXT blob "an upload's blob name"
    }
    entries {
        TEXT scope_id PK, FK
        BLOB key PK
        INTEGER seq PK
        TEXT value_object "R2 object"
        TEXT blob "blob name"
        INTEGER used_at
    }
    blobs {
        TEXT scope_id PK, FK
        TEXT name PK
        TEXT object "R2 object"
        INTEGER stored_at
    }
    garbage {
        INTEGER delete_after PK
        TEXT object PK "R2 object"
    }
    cleanup {
        INTEGER id PK
        INTEGER objects_deleted
    }
```

- **`scopes` is a namespace,** and everything belongs to one. A row of `uploads`, `entries` or `blobs` carries its `scope_id`, and no row refers across namespaces.
- **`uploads` is a write that reserved room:** an upload of a blob. `charged_bytes` is the length of its body. An upload's row holds the blob's name in `blob` from its reservation on. It stays while the bytes arrive and while they wait, and the store that takes the bytes deletes it. A store has no row by default. Where a deployment lowered `LIMITS.unreserved`, a store of a longer value reserves too, and its row is deleted at its publication.
- **`entries` holds a key's entries,** numbered by `seq`. An entry names its blob by `(scope_id, blob)`, or has none.
- **`blobs` maps a name to an object.** A blob has one entry or more, and leaves with the last one.
- **`garbage` and `cleanup` refer to no table.** `garbage` holds the names of R2 objects that no other row names any more. `cleanup` is one row, a switch for Cron.
- **`scopes.charged_bytes` and `scopes.entry_count`** equal what the namespace's entries and blobs hold. A publication charges what its store adds, and the trigger on `entries` uncharges what leaves. `deployment` is one row, and its limits bound the sum over `scopes`.

### R2 objects

A store writes a value object and an upload writes a blob object, each under an upload ID of its own. No object is ever rewritten. The diagram shows two entries after one upload and two stores. The first store took the uploaded bytes. The second named the same blob, which the namespace held by then, so no bytes were sent for it.

```mermaid
flowchart LR
    subgraph D1["D1 · rows"]
        E1["entries<br/>key A, seq 1"]
        E2["entries<br/>key B, seq 1"]
        B["blobs<br/>name sha256-9f2c…"]
        E1 -.->|blob| B
        E2 -.->|blob| B
    end
    subgraph R2["Private R2 · immutable objects"]
        V1["v2_/namespace/upload-2/value"]
        O["v2_/namespace/upload-1/blob"]
        V2["v2_/namespace/upload-3/value"]
    end
    E1 -->|value_object| V1
    B -->|object| O
    E2 -->|value_object| V2
```

- **An entry owns its value object.** One row, one object.
- **Entries share a blob by its name.** The `blobs` row names the object, so a blob's bytes are stored once per namespace however many entries name it.
- **New bytes for a name go to a new object.** The `blobs` row then moves to it, and the old object is deleted later.

A row names an object at every moment but one, so cleanup finds it from D1 alone. The exception is the value object of a store that reserved nothing, as every store does by default, between its R2 write and its publication:

```mermaid
flowchart LR
    W["Written<br/>named by an uploads row,<br/>or by no row yet"]
    L["Live<br/>named by an entries or blobs row"]
    Q["Queued<br/>named by a garbage row"]
    X(["Deleted from R2"])
    W -->|"publication"| L
    L -->|"its row is dropped"| Q
    Q -->|"Cron, ten minutes later"| X
    W -.->|"the write failed,<br/>or no store took the blob"| X
    L -.->|"Cron's expiry"| X
    L -.->|"R2, at the age limit"| X
```

- **Written.** For an upload, and for a store that reserves, the `uploads` row exists before the object and names it. When the write fails, Cron deletes the object ten minutes after the lease ended. An uploaded blob waits in this state for its store. It leaves the same way when no store names it within its lease, or when a store takes an upload of its name that reserved later.
- **Written, by no row yet.** A store that reserves nothing, any store under the default limits, writes its value object before its first row, the entry. When it fails and knows that it published nothing, it deletes the object itself, once its own write to R2 has settled. When it can't know, when the delete fails, or when the Worker stops between the R2 write and the delete, the object stays until the age limit: at most 4 MiB, in no count.
- **Live.** Publication hands the value object to the entry and a waiting blob object to the `blobs` row. The same transaction deletes the store's own `uploads` row, when it has one, and the row of the upload whose bytes it took, and it ends the leases of that name's uploads that reserved before that one.
- **Queued.** When a store drops an entry, a blob leaves with its last entry, or a blob's name moves to new bytes, a trigger puts the object's name in `garbage`. A fetch or a download that selected the object a moment earlier can still finish.
- **Cron's expiry skips the wait for value objects.** No fetch has selected an entry in the ten minutes since it went, so Cron deletes the value objects itself, then the rows (section 7).
- **R2 deletes every object at its age limit,** whatever names it: 90 days after its creation, or two days past a retention and a half where that is longer (section 6). The Worker drops the row of an object it finds gone.

### Schema

```sql
ALTER TABLE scopes ADD COLUMN purged_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE deployment ADD COLUMN near_limit_at INTEGER NOT NULL DEFAULT 0;
CREATE TABLE uploads (
  upload_id TEXT PRIMARY KEY,
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  seq INTEGER NOT NULL,
  policy_version INTEGER NOT NULL,
  token_exp INTEGER NOT NULL,
  lease_until INTEGER NOT NULL,
  value_object TEXT NOT NULL,
  blob_object TEXT NOT NULL,
  charged_bytes INTEGER NOT NULL CHECK (charged_bytes >= 0),
  blob TEXT,
  blob_size INTEGER CHECK (blob_size >= 0)
) WITHOUT ROWID;
CREATE TABLE blobs (
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  name TEXT NOT NULL,
  object TEXT NOT NULL,
  size INTEGER NOT NULL CHECK (size >= 0),
  stored_at INTEGER NOT NULL,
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
  PRIMARY KEY (scope_id, key, seq)
) WITHOUT ROWID;
CREATE INDEX entries_used ON entries(scope_id, used_at);
CREATE INDEX entries_blob ON entries(scope_id, blob) WHERE blob IS NOT NULL;
CREATE TABLE garbage (
  delete_after INTEGER NOT NULL,
  object TEXT NOT NULL,
  PRIMARY KEY (delete_after, object)
) WITHOUT ROWID;
CREATE TABLE cleanup (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  objects_deleted INTEGER NOT NULL DEFAULT 0 CHECK (objects_deleted IN (0, 1))
);
```

- **`uploads`** is a write that reserved room: an upload of a blob, or a store of a value longer than `LIMITS.unreserved`, which no value is by default. Its row exists before the write puts its R2 object, so cleanup finds every object such a write left when it failed. A store that reserves nothing has no row here, and deletes its own object when it fails. `blob` and `blob_size` are an upload's name and length, set by its reservation, and null for a store. No statement marks the row when the bytes have arrived: a store that names the blob asks R2 for the object. `seq` is one more than the highest number in the table when the row is inserted, so of two rows that exist together, the one that reserved later has the higher number. The statement that inserts the row reads every row of the table for their sum, and takes the highest number in the same pass: no row more is read, and no index is needed. `lease_until` is 15 minutes after the reservation, and the bytes wait for a store until then. The table replaces the `pending` state of a generation: a row is a store that hasn't published, or a blob that no store has taken. It has no rowid: with one, every such write wrote a second row for the primary key's index.
- **`entries`** has one row per entry. `seq` numbers a key's stores, so the newest sort first within one second. `used_at` is the time of the store, then of the last recorded use.
- **`blobs`** maps a name to the R2 object that holds its bytes. New bytes for a name are written to a new object, and the row then moves to it. A reader gets the old bytes or the new ones. `stored_at` is the time of the store that gave the name its bytes.
- **`entries.blob` has no foreign key.** The publication and the triggers keep an entry's blob in place. With the key declared, SQLite checked every deleted blob against its namespace's entries, and the index it picked for that check read every one of them.
- **`garbage`** lists R2 objects that no row names any more, with the time after which Cron may delete them.
- **`cleanup`** holds one row, a switch that Cron sets around the deletes of section 7.
- **`scopes.purged_at`** is the time of the namespace's last purge, 0 without one.
- **`deployment.near_limit_at`** is the last time a store found the deployment at four fifths of one of its limits, to the hour, and 0 before the first. Fetches read it to decide how often to record a use (section 6).

**Existence is a condition on two times.** An entry exists for readers while `used_at > max(now - kept, purged_at)`, where `kept` is a retention and a half (section 6), and a blob while `stored_at > purged_at`. A fetch, the recording of a use, a blob download and a store that names a blob the namespace holds all apply it. An upload's bytes have a condition of their own: R2 holds the object at the reserved length, the upload's lease still runs, its policy version is the namespace's, and it reserved after the namespace's last purge. A row that fails it is gone for readers whether or not Cron removed it. A longer retention changes the condition, and brings back the rows that Cron hasn't removed yet (section 9). A store records `max(now, purged_at + 1)` for what it adds, so a store in the second of a purge is visible. An upload's lease starts at that time too, so a store takes an upload that reserved in the second of a purge or later, and none that reserved before it.

**Object names.** A store writes `v2_/<namespace>/<upload id>/value`, and an upload writes `v2_/<namespace>/<upload id>/blob`, each under an ID of its own. Object names are never reused. A namespace's name can't contain `_`, so no object of this version sits under a prefix that a version 1 object uses (`<namespace>/`).

**A publication charges, and one trigger uncharges.** `scopes.charged_bytes` is the sum of the namespace's entries' values and its blobs, and `scopes.entry_count` the number of its entries. A blob that eight entries name is charged once.

- **The publication charges what its store adds in one statement:** the entry, its value, and the waiting bytes that its blob takes, less the bytes that the name held before. That is one written row. A trigger on each insert wrote the counters once for the entry and once more for the blob.
- **The trigger on `entries` uncharges what leaves,** because entries leave through many statements: a store past N, a full namespace, a fetch that found no value object, Cron. It uncharges the entry, its value, and the blob's bytes when the blob leaves with it. That is one written row. A second trigger, on `blobs`, wrote the counters once more for the blob.
- **A reservation is charged to no counter.** A write that reserves adds the `charged_bytes` of the rows of `uploads` to the counters when it checks a limit, and the eviction after a publication leaves them out (section 6). An upload, a store that reserves and a store that names a blob read each of those rows, a write in flight or a blob that waits for its store, once per statement that sums them or looks for a name's uploads (section 11). A store without a blob that reserves nothing reads none. A charge in the counter was two written rows per write that reserves, one to add it and one to take it back.
- **A statement that inserts an entry or a blob by hand charges the namespace itself.** The tests and the deployed suite's fixtures do.
- **A statement that deletes a blob's row uncharges the blob itself.** The Worker has one: a download that finds its object gone removes the row and uncharges it in one batch (section 6).

**Every way an entry leaves runs one trigger.** `release_entry` fires after a row of `entries` is deleted. It uncharges the value, and the blob's bytes when no other entry names the blob. It queues the value object in `garbage` and deletes that blob, whose own trigger queues the blob's object. A store past N, a full namespace, a fetch that found no value object and Cron's expiry are all a `DELETE FROM entries`. Cron deletes the value objects itself first and tells the trigger so (section 7).

**The deployment keeps no counters.** Its usage is the sum over `scopes`, at most 100 rows. Every store reads it with its publication: 1 row per registered namespace. An upload reads it twice when it reserves. A store that reserves reads it three times, or once when it names a blob and makes no room for its value (section 6). RFC 0001 updated a deployment row on every store.

### An upload, step by step

1. **Reserve.** One batch inserts the `uploads` row if the policy still holds. The row holds the blob's name and the request's `Content-Length`, which must fit the namespace and the deployment beside what they hold and what the other rows of `uploads` reserve. When it doesn't fit, section 6 makes room. The 15 minute lease starts here.
2. **Write.** The Worker passes the request's body to R2 in one `put`, to the row's blob object. The runtime copies the bytes as they arrive, whatever their number. An upload that fails or stops while its body arrives leaves no object, since R2 keeps nothing of a write that ends before its stated length.
3. **Answer.** The upload answers `200` once R2 holds the object. No statement follows the `put`: the reservation is the one row an upload writes, and the object says that the bytes arrived. The bytes wait under the name until a store takes them or the lease ends, and the row keeps its reservation.
4. **An upload that fails,** or whose client leaves (section 8), ends its lease: 1 row read and 1 written. Cron removes its row and its object after the grace period, as it removes the row and the object of bytes that no store took.

### A store, step by step

The query that reads the namespace's policy also reads what the namespace has for the blob that the store names: whether it holds the blob, young enough to share (section 6), and the name's uploads whose leases run, the 32 newest at most. The Worker asks R2 for the uploads' objects with a `head` each, newest first, and takes the first upload whose bytes R2 holds. With no such upload and no held blob, the store is `404` and writes nothing. Under the default limits a store reserves nothing: it has no row in `uploads` and starts at step 2. Step 1 is for a deployment that lowered `LIMITS.unreserved` below the value limit (section 8): a store of a longer value then reserves its length before it writes.

1. **Reserve,** when the value is longer than `LIMITS.unreserved`. One batch inserts the `uploads` row if the policy still holds. The row holds the request's `Content-Length`, the value's length, which must fit the namespace and the deployment beside what they hold and what the other rows of `uploads` reserve. When it doesn't fit, section 6 makes room. A store that names a blob inserts the row whether or not it fits.
2. **Write.** The Worker passes the request's body to R2 in one `put`, to the store's value object. A store that fails or stops while its value arrives leaves no object.
3. **Publish.** One batch, which D1 runs as one transaction:
   - insert the entry with the key's next `seq`, if the store may still publish, the entry by itself fits both byte limits and, for a store that names a blob, the namespace still has bytes for it
   - charge the namespace's counters for the entry and for the bytes that its blob's name gains
   - with waiting bytes, insert the blob's row or move it to the upload's object
   - delete the key's entries beyond its `entries_per_key` most recently used
   - with waiting bytes, end the leases of the name's uploads that reserved before the one taken, which writes a row only when uploads of one name overlap
   - with waiting bytes, delete the upload that held them, which releases what it reserved
   - delete the store's own upload, when it has one, which releases what it reserved
4. **A store may publish** while the policy is the one it started under and its token is valid. A store carries the policy version that the request read and its token's expiry, and the first statement compares both with the database. A store that reserved proves it by its row instead: the lease and the token's expiry in it, and the policy version it reserved under. The same statement adds the value's length to that of the blob the publication gives the entry, the waiting upload while the store can take it or else the blob the name holds, and compares the sum with the byte limits of the namespace and the deployment as they are then. An entry of exactly a limit's length fits. A limit lowered after the publication leaves the entry stored, and the next stores and uploads drop what is over it (section 6).
5. **A guard that fails changes nothing:** every later statement in the batch acts only if the first one inserted the entry, which it finds by the store's value object. A store that reserved must also still have its row, which the batch deletes last, so a second run of the batch changes nothing. No statement marks the upload as published first. That mark was a written row per store. The store answers `404` when the named blob is missing, `413` when the entry is longer than a byte limit, and `503 (publication_guard)` otherwise. The `413` also answers a store whose policy changed: a new try with the same blob meets the same limit.
6. **One time decides whether the store takes the waiting upload.** The first statement compares the upload's lease with the clock, and gives the entry that time as `used_at`. The statements that charge the blob and move its name compare the lease with `used_at`. The clock moves between the statements of a batch: compared with it each time, a lease that ends inside the batch would leave an entry whose blob has no row, or bytes charged for no blob. The later statements can't leave the lease out either. A publication of newer bytes ends the leases of the name's older uploads, and a store that took such an upload would move the name back to older bytes. Such a store shares the blob that holds the newer bytes.
7. **A store that reserved and fails** ends its lease. Cron removes its row and its object after the grace period.
8. **A store that reserved nothing and fails** has no row for Cron to find. It deletes its value object itself, after it answered, when it knows that it published nothing: it failed before the publication, or D1 answered that a guard refused it. The delete waits until the store's write to R2 has settled. A deadline or a client that leaves (section 8) ends the store while the write is still on its way, and R2 keeps the last write to complete: a delete sent first would find nothing, and the write would then leave its object. When the store ends before it has D1's answer to the publication, the entry may exist, so the object stays, and R2 deletes it at the age limit (section 6).

A store that names a blob the namespace holds checks the blob and inserts its entry in the same transaction that a drop would delete the blob in. It either keeps the blob alive or gets `404`. That `404` comes after the store wrote its value, and only when the blob left after the first query found it. Two stores that name the same waiting bytes both publish: the first takes the bytes, and the second names the blob that the first published. An upload of the name that reserved earlier can't move the name to its bytes afterwards: its lease ended with that publication, and the next store shares the published blob. An upload that reserved later keeps its lease, and the next store takes its bytes once R2 holds them.

## 6. Dropping records

| Rule              | This server                                                                                  |
| ----------------- | -------------------------------------------------------------------------------------------- |
| A use             | A fetch that returns the entry                                                               |
| Recording a use   | When the recorded time is half a retention old, or a day old near a limit                    |
| Expiry            | A retention and a half after the recorded use: 7 to 10.5 days after the last use by default  |
| Entries per key   | `entries_per_key`, 8 by default, at most 16. A store keeps the key's most recently used ones |
| Entries           | `entry_limit` counts entries, 20,000 by default for a namespace and for the deployment       |
| A full namespace  | Its least recently used entries go until the write fits, one entry for most stores           |
| A full deployment | The namespace that holds the most gives up its least recently used entries                   |
| A blob            | Goes with the last entry that names it                                                       |
| A dropped object  | Deleted from R2 ten minutes after its record                                                 |
| An object's age   | R2 deletes it 90 days after its creation, or two days past a retention and a half if longer  |
| Sharing a blob    | Until two days before R2 deletes its object                                                  |

- **Recording a use** is one `UPDATE` in `ctx.waitUntil`, after the response is sent, for the entries of the answer whose recorded time is old enough. It writes 2 rows per entry. An entry the fetch didn't return keeps its time, an expired entry of the same key included. The write skips an entry that expired or was purged after the fetch read it, and every entry of a namespace disabled since, so a late write brings nothing back. A failed write is logged and the fetch still succeeds.
- **A namespace with room records a use when the recorded time is half a retention old,** 3.5 days by default. No store drops such a namespace's entries by their order, so the recorded time has one job: to keep an entry that runs still read from expiring. An entry that some run fetches every day costs 2 written rows every 3.5 days, 0.57 a day, where a record a day costs 2.
- **A namespace near a limit records a use when the recorded time is a day old,** or a seventh of a retention under a week. It is about to drop its least recently used entries, and their order is the order of the recorded times. A namespace is near a limit in two cases:
  - It holds four fifths of its `entry_limit` or of its `byte_limit`. The fetch reads the namespace's row, which holds both counters.
  - A store found the deployment at four fifths of one of its limits within the last retention. The deployment's usage is the sum over every namespace, a row read per namespace on each fetch that returns an entry. A store reads those sums for its own checks, so the store records the time in `deployment.near_limit_at`, once an hour at most: 1 written row, 24 a day. The fetch reads that time in the deployment's row, which it reads anyway. A full deployment drops entries of the namespace that holds the most, whichever stored, so the time applies to every namespace.
- **An entry exists for a retention and a half after its recorded use.** A use within half a retention of the recorded one is not written, so the half on top keeps the promise of `--retention-days`: an entry stays for the retention after its last use at least. An entry that nothing fetches after its store or its last record stays 10.5 days at the default 7.
- **Expiry takes effect at once.** A fetch filters on `used_at`, so an expired entry isn't returned before Cron deletes its row.
- **Every object has an age limit.** A bucket lifecycle rule per namespace deletes its objects 90 days after their creation, or two days past a retention and a half where that is longer: from a retention of 59 days. RFC 0001 had such a rule at the retention plus two days, and an earlier draft of this RFC had none: an entry lives as long as runs read it, so a rule by age also takes objects that are in use. The rule is back as the backstop for objects that no row names. Cron finds an object through its row, so an object without one would stay for good: after a D1 database is restored or recreated, after a row is edited by hand, or after a defect. A restored database can lack a whole namespace, and the operator then writes no rule for it. One rule for the whole bucket covers those objects, at the longest age that a registered namespace's rule gives, 90 days at least.
- **The Worker repairs what the rule takes.** A fetch that finds a value object gone leaves the entry out and deletes its row (section 3). A download that finds a blob's object gone answers `404` and deletes the blob's row after the response, unless the row names newer bytes by then. The client takes both as a miss, runs the task, uploads the blob's bytes and stores the result. Entries that name the blob keep its name and read the new bytes.
- **An entry in constant use is stored again every 90 days.** Its task runs once more in that time. An entry that no fetch asks for after R2 took its object expires by disuse, within the retention, and counts against the limits until then.
- **A store shares a blob by name until two days before R2 deletes its object:** for 88 days after the blob's bytes were stored, or for a retention and a half where that is longer. After that the store gets `404`, as for a blob the namespace doesn't hold, and the next upload of the bytes, with the store that takes them, makes the blob new. A download is served for as long as R2 holds the object.
- **"Least recently used" goes by the recorded time,** which lags the last use by up to a day in a namespace near a limit. Among entries stored or recorded within one day, the order is the order of those writes: an entry that every run has read since yesterday's record ranks as older than one stored an hour ago that nobody read. The shared cache RFC calls entries used on the same day equally recent. An exact order would cost a write per fetched entry. A namespace whose limits hold more than a day of new entries never drops inside that window, so set `entry_limit` and `byte_limit` above what a day of stores adds.
- **The last fifth is the time a namespace has to bring its times up to date.** An entry fetched after its namespace passed four fifths has a recorded time at most a day behind its last use. An entry whose last fetch came before that keeps a time up to half a retention behind. A namespace that fills its last fifth within a day can therefore drop an entry that was used up to half a retention after the one it should have dropped. A fifth of the default limit is 4,000 entries.
- **A store never drops the entry it adds.** The per-key limit keeps the new entry, which holds the key's highest `seq`, and the most recently used of the others. The eviction after a publication leaves the new entry out too. Neither goes by the recorded time alone: stores within one second record the same time, and a clock that stepped back would rank the new entry last.
- **An upload makes room for its bytes before it writes,** and so does a store that reserves, unless it names a blob. A reservation must fit beside what the namespace and the deployment have published, entries and blobs, and beside every other row of `uploads`. When the reservation doesn't fit, the Worker drops the namespace's least recently used entries until the freed bytes cover the shortfall, and tries again, up to 10 rounds. The drop and the next try share one transaction. When the round frees enough, no other write takes that room, and uploads that arrive together drop what they would drop one after another: in local workerd, 32 at once into a full namespace drop the bytes of 32 and all reserve. If the drop and the next try were two transactions, another write could take the room between them, and an upload that lost its room in every round would get `503 (capacity)`. The first round reads the 16 least recently used entries, the next ones 64, 256, 1,024 and 4,096, and every later one 4,096, so a write that needs little reads little. Ten rounds read 25,936 entries, more than a namespace holds by default.
- **A round drops what is over the limits when it runs.** Stores that publish together each read what all of them added. If each dropped all of it, 16 stores that publish at once into a full namespace would drop up to 136 entries, 1 + 2 + ... + 16. The statement that drops therefore reads the excess again, of the namespace or of the deployment, and drops no more than that. In local workerd, 8, 16 and 32 stores at once into a full namespace of 20,000 entries drop 8, 16 and 32. The round of a reservation counts what is published, every reservation and its own bytes, and drops what they exceed the limit by. After a byte limit was lowered, uploads that arrive together therefore drop the excess once. The round drops nothing when the reservations and the write's own bytes pass a limit by themselves, or when the policy or the token no longer admits the write, since the write then fails whatever leaves. In a full deployment, the same statement picks the namespace that holds the most and drops its entries. It drops none when the write's own namespace is over a limit too, or lacks room for the reservation: other writes took that room after this one read the usage. The next round then starts with the own namespace's entries, and a reservation makes the room of the namespace and of the deployment in one transaction there, so other writes can't take one of the two in every round. Without the condition, 8 stores that publish at once into a deployment at its byte limit, from a namespace with room for one of them, can take 8 entries of another namespace where one is due. Stores of several namespaces that publish at once into a full deployment can still take more entries of the fullest one together than one after another.
- **A store that reserves and names a blob makes no room first.** The entries that leave could be the last to name the blob, and the blob would leave with them. That holds for a store that found waiting bytes too: another store can take them first, or their lease can end, and the store that found them then shares the blob that the name holds. Its row in `uploads` is written whatever the limits leave. The publication names the blob in the transaction that adds the entry, and the eviction after it then makes the room, as for a store that reserves nothing. Until then the namespace can be over its byte limit by the values of such stores in flight. The rule applies only in a deployment that lowered `LIMITS.unreserved`: by default no store reserves. Another write can still drop the blob between the reservation and the publication. The store then gets `404`, as under the default limits, unless it can take waiting bytes.
- **A blob's bytes count once.** An entry frees its value. It frees its blob too when no entry that stays names the blob, because a blob leaves with its last entry. Results copied across branches share one blob: counted for each of them, its bytes would end a round after one entry that frees its value alone.
- **A store makes room for its value after its publication.** It reserved nothing, so its bytes count from the moment its entry exists. If that takes the namespace or the deployment past a byte limit, the first 4 of the same rounds drop least recently used entries until it fits. They look at 1,360 entries, and the next store goes on where they weren't enough. Until then the namespace is over its limit by at most the values of the stores in flight: an isolate admits 32 writes at once, each of 4 MiB at most.
- **The eviction after a publication fits what is published,** entries and blobs, to the limits of the namespace and the deployment. It leaves out what `uploads` reserves: a reservation limits other reservations only. No entry that leaves frees a reserved byte, so counted there, an upload that holds most of a namespace's room would make each store drop least recently used entries without the namespace fitting. The store that takes waiting bytes publishes them, and its own eviction then makes the room.
- **Published and reserved bytes together can pass a byte limit,** by at most what `uploads` reserves. Entries and blobs fit the limit after each publication. The excess lasts until stores take the waiting bytes or Cron removes them: for a blob that no store names, 25 minutes after its upload started, at Cron's next run.
- **In a full deployment the namespace that holds the most gives up entries,** counted with the entry just stored. That entry stays, so a namespace that holds no other entry is passed over, and the one that holds the next most gives up its own.
- **Making room for entries** happens after the publication, and only there: an upload adds no entry, so it drops none for an entry limit. One statement drops the least recently used entries over the limit, 4,096 at most, and a store runs four: 16,384 entries. A store into a full namespace drops one. A namespace can hold one entry more than `entry_limit` per store in flight for a moment. If this eviction fails, the store has still succeeded, and the next store evicts.
- **The entries over a lowered entry limit leave with the next stores, and those over a lowered byte limit with the next stores and uploads,** at 3 written rows each, 5 with a blob, and one more for each object when Cron deletes it. That can be more than the 100,000 rows that D1 Free allows a day (section 11). In local workerd, with 19,990 entries of a blob each and the entry limit lowered from 20,000 to 1,000, the next store wrote 81,924 rows and the one after it 13,043, and they left about 38,000 objects for Cron. On D1 Free, lower a limit in steps.
- **Rows that are gone leave first.** An expired or purged entry that Cron hasn't removed still counts, and its recorded time is older than every live entry's.
- **A store runs at most 11 D1 queries** under the default limits: the namespace's policy, the publication, the hourly record of a deployment near a limit, and 4 rounds of 2 after it. A store that reserves runs at most 22, with 11 tries to reserve, the last 10 with their round in the same batch. D1 Free allows [50 queries per invocation](https://developers.cloudflare.com/d1/platform/limits/), and a batch counts as one. An upload runs at most 12: the namespace's policy and 11 tries to reserve. `test/quota.test.ts` holds the three numbers.
- **`413`** answers a write that no eviction could fit. An upload longer than the namespace's or the deployment's byte limit is refused by its reservation. A store whose entry is longer than one, its value with the blob it names, is refused before it writes anything (section 3), or by its publication when a limit or the blob changed while its value arrived (section 5).
- **`503 (capacity)`** answers an upload, or a store without a blob that reserves, in two cases. The rows of `uploads` hold the room it needs, for writes in flight and for blobs that wait for their stores: dropping every entry wouldn't make it fit, so the Worker drops none, and the answer clears when stores take the blobs, when the stores that reserved publish, or when Cron removes the rows whose leases ended. Or its 10 rounds are over and it still doesn't fit. They look at 25,936 entries of one namespace, more than it holds at the default `entry_limit`, so this takes a higher `entry_limit`, or a deployment byte limit lowered far below what many namespaces hold. For the deployment's limit each round drops from one namespace, the one that holds the most, and frees no more than that one holds: 10 rounds can end after far fewer entries. The entries stay dropped, so the next write goes on from there.
  - **Both cases clear without a change to the store,** so the status is one that a client tries again. `vp run` today sends a store three more times after a `503`, at most 0.5, 1 and 2 seconds apart, and reads no `Retry-After`. A store that fails all four tries is not stored, and the next run that executes the task stores its result.
  - **With the default limits the first case takes 119 uploads of 64 MiB in flight or waiting at once,** in one namespace or across the deployment, and one `vp run` sends 4 at a time.
  - **A write refused for what `uploads` reserves reads 10 rows, and 2 more per row of `uploads`,** whatever the namespace holds, and writes none (measured in local workerd, for an upload and for a store that reserves without a blob: 12 rows with 1 such row, 18 with 4, 74 with 32).
- **Deployment limits.** When the namespaces together pass the deployment's byte or entry limit, the namespace that holds the most bytes in entries and blobs (or the most entries) drops entries, whichever namespace the store came from. Picking by recency across namespaces would need an index over every entry. Namespace limits that add up to less than the deployment's keep this rule from ever running. The defaults don't: a namespace and the deployment both default to 8 GB and 20,000 entries, so a deployment of several namespaces fills as a whole first, and its fullest namespace then pays for every namespace's stores. An operator who wants each repository bounded on its own lowers the namespaces' limits or raises the deployment's.
- **The grace period** covers a fetch or a download that selected an object just before its record was dropped. The bytes are uncharged when the record goes, so a namespace's R2 usage can exceed `charged_bytes` by what was dropped in the last ten minutes plus one Cron interval. The Worker holds R2's response for every object before it answers, inside its 15 second deadline, and streams the bodies afterwards with no deadline. A client that takes more than ten minutes to read an answer or a download relies on R2 finishing a read whose object is deleted meanwhile, which nobody has measured. If R2 doesn't, the body ends short and the client's read fails.

## 7. Cleanup

Cron runs every five minutes, as before, and does three jobs. Each is safe to repeat, and a failure in one doesn't stop the others.

1. **Expire.** Select up to `GC_BATCH_SIZE` entries that have been gone for ten minutes: last recorded as used a retention and a half and ten minutes ago, or stored before a purge that is ten minutes old. The namespaces that have such entries take turns, an entry each, the least recently used first: a namespace with a backlog doesn't hold back the others, and a namespace alone gets the whole batch. Delete their value objects in one R2 call, then their rows in one batch.
2. **Remove abandoned uploads.** Take up to `GC_BATCH_SIZE` uploads whose lease ended more than ten minutes ago: writes that failed, and uploaded blobs that no store took, among them the uploads whose leases a store ended when it took one of their name that reserved later. Delete both objects that the row names, delete the row. A delete that fails keeps the uploads and their reservations for the next run.
3. **Delete objects.** Delete up to 1,000 objects of `garbage` whose time has come, in one R2 call, then their rows.

**Expiry deletes objects before rows.** No fetch selected these entries in the last ten minutes, so their value objects need no further wait:

- **The batch sets `cleanup.objects_deleted` to 1, deletes the rows and sets it back to 0.** D1 runs a batch as one transaction. While the switch is 1, `release_entry` queues no `garbage` row for a value object. An expired entry leaves for 2 rows written, its own and its namespace's counters. Through `garbage` it took 4.
- **A blob still waits in `garbage`.** Its row serves downloads until its last entry's row is deleted, so its object gets the grace period from that moment.
- **A run that stops between the two steps** leaves rows whose objects are gone. No reader sees those rows, and the next run deletes them.
- **The delete names each row by namespace, key, `seq` and value object.** A key's `seq` comes back after its newest entry left, and a row that took a selected row's place keeps its object.

`GC_BATCH_SIZE` stays 16 on the `free` profile and 256 on `paid`. It bounds what a run reads and writes: 2 rows written per entry, 4 when its blob leaves with it, and 2 per run for the switch. A run with nothing to do writes nothing and reads 2 or 3 rows per namespace, 7 in a deployment of two: its statement starts from `scopes` and looks for each namespace's oldest entry through `entries_used`. A run that removes entries reads about 4 rows to select each one, however long the backlogs are. A run reads about 11 rows in all for each entry it removes, 13 when its blob leaves with it, and deleting the blob's `garbage` row in a later run writes one more.

At 16 entries a run, Cron expires 4,608 entries a day. With the default limits that is 2.4 times what can expire. An entry expires after a retention and a half without a recorded use, 10.5 days by default, so a deployment of 20,000 entries has 1,905 a day to expire at most. One that stores more than that reaches its entry limit first, and its stores drop entries before they expire. More than 4,608 entries a day can expire only with a retention under 2.9 days at the default entry limit, or with a deployment entry limit over 48,384 at the default retention. The entries past the batch then leave through stores: 4 written rows each where Cron's expiry writes 2, and 7 where it writes 5 for an entry that leaves with its blob, measured in local workerd with the delete of each `garbage` row counted.

The batch bounds the share of a day's written rows that Cron takes. Removing a backlog writes the same rows at any batch size, and the batch spreads them over days. A backlog comes from a purge, a shortened retention, or a day of many stores whose entries expire together. A purge of a namespace of 20,000 entries with a blob each writes about 100,000 rows, a whole day of D1 Free's. At 16 a run, Cron removes them in 4.3 days and writes at most 23,616 rows a day. At 64 a run it would take 1.1 days and write up to 92,736 rows a day, and once a day's written rows are spent, every D1 query fails until midnight UTC, fetches included (section 11). Until Cron removes them, no reader sees the entries, and their bytes still count toward the byte limits.

**All three jobs have run on Cloudflare.** Two runs of uploads and stores, on 2026-12-22 and 2026-12-23 (UTC), wrote 34 objects to a deployment of `2987d73` with the `free` profile. The deployment has a Worker, a database and a bucket of its own, apart from shared staging. Four of the objects held the values and blobs of two entries that later stores dropped, and two held uploads that no store named.

- **Jobs 2 and 3:** four hours after the second run, `uploads` and `garbage` were empty and the bucket held 28 objects, the ones that the 24 entries and 4 blobs named. Cron had deleted the other six.
- **Job 1, then job 3 again:** a purge withdrew the 24 entries. A script read D1 and listed the bucket about once a minute. The first batch of 16 entries was gone within 12 minutes of the purge and the other 8 within 17. The objects of three blobs were gone within 22 minutes, and the last one within 27.
- **Accounting:** at every reading, each object in the bucket had a row in D1, and each entry and blob had its object. At the end `charged_bytes` and `entry_count` were 0.
- **Not covered:** expiry by disuse. One statement selects purged entries and unused ones, and local tests run it for both.

**R2 lifecycle.** The operator installs:

- one rule for the whole bucket that aborts unfinished multipart uploads after one day. This version starts none: the rule removes what a version 1 Worker left unfinished
- one rule per namespace, with prefix `v2_/<namespace>/`, that deletes its objects at their age limit (section 6): 90 days, or two days past a retention and a half where that is longer
- one rule for the whole bucket that deletes an object at the longest of those age limits, 90 days at least. R2 deletes an object at the earliest age that a matching rule gives, so this rule decides for the objects of a namespace that the database doesn't name. A D1 database restored to a point before a namespace was registered leaves such objects: no row names them, and the operator writes no rule for their namespace
- one rule per namespace, with prefix `<namespace>/`, that deletes objects after one day. Version 1 objects sit under that prefix, and the migration deleted their records. No object of this version does.

`setup`, `bind`, `upgrade` and a change of `--retention-days` write the rules. R2 takes up to a day to act on a rule.

`teardown` replaces them with one rule that deletes every object (section 9).

`deployment.retention_high_water_seconds` and its triggers are gone. They kept the one bucket-wide rule above the longest retention any namespace had held, so that R2 never took a live object. Each namespace now has its own rule, and the Worker repairs an entry whose object R2 took.

## 8. Limits

| Resource                           | RFC 0001 and RFC 0003                | This RFC                                                                                       |
| ---------------------------------- | ------------------------------------ | ---------------------------------------------------------------------------------------------- |
| Key                                | 16 KiB                               | 1 KiB                                                                                          |
| Fetch request                      | 40 KiB                               | 128 KiB                                                                                        |
| Keys read by a fetch               | 1                                    | 64                                                                                             |
| Values in a fetch's answer         | N × 4 MiB                            | 8 MiB past the first key                                                                       |
| Entries in a fetch's answer        | N                                    | 128                                                                                            |
| Rows a fetch's statement returns   | N                                    | 129                                                                                            |
| Blob name                          |                                      | 128 characters                                                                                 |
| Store request                      | 72 MiB                               | a value of 4 MiB; its blob is a request of its own, 64 MiB                                     |
| Store metadata                     | 5 MiB                                | removed                                                                                        |
| Multipart headers                  | 8 KiB per part                       | removed                                                                                        |
| Write without a length             | a store reserves 72 MiB              | `411`                                                                                          |
| Store that reserves nothing        |                                      | every store: `unreserved` is the value limit, 4 MiB                                            |
| Uploads of a name a store looks at |                                      | 32                                                                                             |
| Reads without a token              | unlimited since November 2026        | 6,000 keys a minute                                                                            |
| Writes at once, per isolate        | 2 stores                             | 32 stores and uploads                                                                          |
| Time for a fetch's body to arrive  | 15 seconds, the fetch's own deadline | 5 seconds                                                                                      |
| Eviction rounds per store          |                                      | 10 before, 4 after                                                                             |
| Entries dropped per round          |                                      | 4,096, and twice that for a reservation that lacks room in its namespace and in the deployment |
| Entries expired per Cron run       |                                      | 16 (`paid`: 256)                                                                               |
| Objects deleted per Cron run       | 16 (`paid`: 256)                     | 1,000                                                                                          |
| An object's age                    | retention plus 2 days                | 90 days, or 1.5 × retention plus 2 days                                                        |

- **1 KiB keys** are the shared cache RFC's bound: a cache version, a 32-byte digest and a branch. A longer key is `413`.
- **64 keys** fit one D1 statement, which takes 100 bound parameters. A fetch body of 64 keys of 1 KiB is 64.2 KiB.
- **6,000 keys a minute** bound the anonymous reads of one address in one namespace (section 3). `setup --anonymous-reads` changes the number or turns the limit off.
- **`LIMITS`** gains `answer`, the bytes of values in a fetch's answer. Like the other limits, it can be lowered and not raised. It loses `store`, `metadata` and `headers`, which bounded a multipart body. The Worker refuses a `LIMITS` that names one of them, like any name it doesn't know, or that holds a `key` over 1 KiB, which version 1 allowed: every request is then `500`. `setup` and `upgrade` therefore stop at such a `LIMITS` before the migration. A lowered `value` or `blob` limit applies to stores and uploads: a fetch and a download return what the namespace already holds, whatever its size.
- **`unreserved` is 4 MiB, the value limit,** so no store reserves, and only an upload does. A reservation costs a store 2 written rows, 18 rows read when it has no blob (25 at the byte limit) or 10 to 14 when it names one, and a D1 round trip, whatever its value's length (section 13). `vp run` compresses values since Vite+ 1.6.0, and [RFC 0003](0003-several-entries-per-key.md#5-costs-and-limits) measured compressed ones of 9.1 KB at the median, 123 KB at the 90th percentile and 191 KB at most. A deployment whose clients ran Vite+ 1.5.0, which sent values uncompressed, averaged 669 KB a value. No store of any of these sizes reserves. The default gives up two things. A value is outside the byte limits until its entry exists: stores in flight can take a namespace past its byte limit for a moment, by at most 32 writes of 4 MiB at once per isolate, and the eviction after each publication brings it back (section 6). And a failed store has no row for Cron to find: an object that the Worker couldn't delete, 4 MiB at most, stays until the lifecycle rule's age limit (section 5). A deployment that lowers `LIMITS.unreserved` gets both back for the stores of longer values. They reserve their length before they write, so the byte limits hold while they are in flight, and Cron finds the object of one that failed. The exception is a store that names a blob: it reserves without making room, and passes a full namespace's limit by its value until it publishes (section 6).
- **A byte limit bounds what is published, and a reservation bounds other reservations.** Entries and blobs fit `byte_limit` after each publication. An upload fits it beside them and beside every other row of `uploads` when it reserves, or gets `413` or `503 (capacity)`. A store whose entry alone is longer than a byte limit, its value with the blob it names, gets `413` before it writes (section 3), or at its publication when a limit or the blob changed while its value arrived (section 5). A store that publishes beside an upload counts no reservation, so published and reserved bytes together can pass the limit by at most what `uploads` reserves (section 6).
- **Writes are admitted by count,** 32 stores and uploads at once per isolate. A write holds no buffer of its body: R2 takes a store's value and an upload's blob from the runtime as they arrive (section 5). RFC 0001 admitted two stores per isolate, because each allocated its buffers at their limits. The deployed suite's maximum payload case sends four uploads of 64 MiB at once, each followed by a store of a 4 MiB value.
- **A request without a slot waits,** a write up to 30 seconds and a read up to 10, as before, and then gets `503 (concurrency_limit)`. It looks for a free slot every 50 ms, and the Worker has read none of its body meanwhile.
- **Reads are admitted by count,** 32 per isolate, as before. A read holds its slot while it reads its request body, makes its lookups in D1 and R2 and reads the values of at most 64 KiB. The rest of its answer streams after the slot is free.
- **Cloudflare's edge read the body of an upload whole before the Worker ran,** in every CI run that looked. In two runs on 2026-12-22 an upload of 64 MiB had no row five seconds after all but its last byte were sent, and got one once the last byte followed. In a run before them an upload stopped one byte short of 4 MiB. It got no row, and the edge reset the connection 15 seconds after the last byte that came. A client that sends slowly therefore holds no slot there: a write holds one for its queries and its write to R2. Cloudflare's documentation doesn't describe this. The runs sent their uploads to a `workers.dev` address with Node's `fetch`, and nobody has tried a custom domain or a fetch that never finishes its body. The server doesn't rely on the edge: the counts above, the deadlines and the rules below hold for a body that arrives while the Worker runs, as in local workerd.
- **A fetch's body has 5 seconds to arrive,** then the fetch is `503 (deadline)`. The fetch holds a slot meanwhile, and the read limit counts it only afterwards. So 32 fetches that never finish their bodies hold up an isolate's other reads for 5 seconds. In local workerd a fetch that came half a second after them waited 4.5 seconds for its slot. When a fetch's body had the 15 seconds of a read, such a fetch was refused after its 10. A sender that repeats the 32 every 5 seconds still delays the reads, unless Cloudflare's edge holds these fetches back as it held the uploads above.
- **A request whose client leaves gives its slot back.** When a client disconnects, the runtime stops the request where it stands, before the handler's `finally` that releases the slot. After 32 such reads an isolate would refuse every read for as long as it lives, and after 32 such writes every write. Reads need no token. Two parts prevent that:
  - **`enable_request_signal` ends the work at once.** With this [compatibility flag](https://developers.cloudflare.com/workers/configuration/compatibility-flags/#enable-requestsignal-for-incoming-requests), which the template sets, the request's signal fires when the client disconnects, and the request's deadline listens to it. A request that waits for a slot leaves the queue before it runs a query, an upload ends its lease, and a store that published nothing deletes its value object (section 5). The request log then has the outcome `deadline`.
  - **`ctx.waitUntil` lets the handler reach its end on a deployment without the flag,** such as a repository that the Deploy to Cloudflare button created and that keeps its earlier `wrangler.jsonc`. The Worker gives the handler's promise to [`waitUntil`](https://developers.cloudflare.com/workers/runtime-apis/context/#waituntil), and the runtime keeps it running for up to 30 seconds after the client left. Queries finish, a body that was still arriving fails, and the `finally` releases the slot. The runtime cancels what takes longer, and such a request keeps its slot.
  - **The check of a token goes to `waitUntil` by itself,** on every deployment. It can be loading GitHub's keys, which the isolate's next requests need, and the signal ends only the request that asked for them.
  - **Measured in local workerd:** the clients of 32 fetches and 32 uploads left before their bodies were complete. The next fetch and the next store then had a slot at once, and all 32 leases had ended, with the flag and without it. Without both parts the next fetch was refused after 10 seconds and the next store after 30. On Cloudflare the deployed suite aborts an upload once D1 has its row, and checks that its lease ends within 30 seconds. In two CI runs the client left after the last byte, while the Worker still ran. The tail recorded both uploads as `canceled`, 104 and 143 ms after they started, and both leases ended.
- **The request log carries `admission_ms`,** the time a request waited for a slot, also when it got none. Requests that wait show that the count binds.
- **The value and blob limits, the deadlines and the upload lease** are unchanged. A store or an upload has two minutes, and a read 15 seconds, of which a fetch's body has 5. The lease runs from an upload's reservation, so an uploaded blob waits for its store for what is left of the 15 minutes.
- **The `FETCH_ENTRY_LIMIT` variable is not added.** An earlier draft capped a fetch at 40 entries on Workers Free, on the reading that a request gets 50 subrequests in all. Workers Free allows [50 subrequests to external services and 1,000 to Cloudflare services](https://developers.cloudflare.com/workers/platform/limits/#subrequests), and R2 reads are the second kind.

## 9. Operator

- **`setup` and `bind`** no longer record a default branch.
- **`setup --anonymous-reads <keys a minute>|off`** sets the read limit of section 3 for the deployment: 1 to 1,000,000, or `off` for a Worker without the binding. Without the flag `setup` writes the template's 6,000, as it writes the `free` profile without `--profile`, so an operator who chose another number repeats the flag. `upgrade` adds the template's limit to a saved configuration that has no setting for it, and keeps a chosen number and `off`. The Deploy to Cloudflare input is `CACHE_ANONYMOUS_READS`.
- **A rate limit's `namespace_id`** is an integer that the account's bindings share: two Workers with the same one share their counts. `setup` derives it from the deployment's name, so two deployments in one account count apart.
- **`policy --pull-requests on|off`** keeps its meaning and its default, off. A pull request's base no longer matters.
- **`policy --retention-days`** now counts from an entry's last use. It writes the lifecycle rules twice, the namespace's and the one for the whole bucket: for the longer of the old and the new retention before the policy changes, and for the new one after it. Under a rule that is too short, R2 would take objects that the retention keeps. A longer retention brings back the entries that the shorter one hid and Cron hasn't removed. From 59 days it also lengthens the time a blob is shared by name, so a blob stored longer ago than the old rule's 90 days can be named again although R2 deleted its object under that rule. The first download of such a blob answers `404` and removes its row, and the next upload sends the bytes.
- **`bind`** installs the new namespace's lifecycle rule before it deploys.
- **A command refuses the options and names that it doesn't read,** before any call. `bind --writes off` used to register a namespace that takes writes, and `deployment docs --enabled off` to switch off the whole deployment.
- **The operator stops on a database that lacks a migration.** `cf` asks before it applies one, and exits with 0 when the answer is No. So `setup` and `upgrade` compare the files of `migrations/` with the table `d1_migrations` after their migration step, and `bind`, `status`, `purge` and `policy --retention-days` do so before anything else. Each stops with the names of the missing files, before it writes a lifecycle rule or deploys. `deployment` and `teardown` work on every earlier schema too, and the other changes of `policy` from migration 0003 on, so an operator can stop a deployment from any checkout.
- **`purge`** disables the namespace, records the time in `scopes.purged_at` (never an earlier one than it holds) and ends its uploads' leases. It writes one row to `scopes` whatever the namespace holds. Everything stored up to that second is gone for readers, and stays gone when the operator enables the namespace again. Cron then removes rows and objects, `GC_BATCH_SIZE` entries per run: 20,000 entries take about four days on the `free` profile and seven hours on `paid`, and longer while other namespaces have entries to remove. Until then they count against the limits, and a full namespace drops them first.
- **`teardown`** disables the deployment, deletes the Worker, installs one lifecycle rule that deletes every object after a day, deletes the database and tries to delete the bucket. R2 refuses to delete a bucket that holds objects, and removes them within about two days: the operator runs `teardown` again then. It writes no row per entry and waits for no Cron run.
- **`status`** reports counts of entries, blobs, uploads in flight and objects waiting for deletion. A blob that waits for its store counts as an upload in flight. It counts the rows themselves, next to the namespaces' counters, so one call reads every row of those four tables. `cleanup_delay_seconds` says how long the oldest expired entry, ended upload or dropped object has been due: Cron removes each kind in a job of its own, and a job that fails or falls behind shows there.
- **`--entry-limit`** counts entries. RFC 0003 counted keys, each with up to 16 entries, so 20,000 keys bounded 320,000 rows. D1 rows and R2 objects follow entries. The shared cache RFC gives each input state of each task its own key, so a namespace holds many more entries than under RFC 0003. A limit that is too small now costs hits, where it used to refuse stores. Lowering it far below what a namespace holds can spend a day of D1 Free's written rows in the next store or two, and lowering `--byte-limit` that far can spend one in the next upload (section 6).

## 10. Rollout

- **Migration `0004_protocol_version_2`** drops the four cache tables, the association columns, `scopes.branch`, the deployment's counters and `retention_high_water_seconds`. It resets every namespace's counters to zero. Namespace registrations, limits, `entries_per_key` and the `pull_requests` switch stay as they are.
- **No data moves.** Every version 2 key carries a new cache version, so no version 2 client would read a version 1 entry. The upgrade starts with an empty cache.
- **No released Vite+ speaks version 2** as of December 2026. The latest release is 1.11.1. After the upgrade every request of a version 1 client gets the `400` of section 3: its runs pass, execute every task and store nothing. A normal run of Vite+ 1.11.1 says `remote cache fetch failed` for each task, and `vp run -v` or `vp run --last-details` shows the server's message. A deployment in use therefore stays on version 1, at the last commit of `main` before this change, until a Vite+ release speaks version 2. A new deployment from a later `main` has no client before that release either.
- **The client can ship first.** A version 2 client falls back to version 1 requests against a version 1 server. A repository that upgrades Vite+ after its server moved runs without a remote cache in between.
- **The production workflow deploys the head of `main` and nothing else.** Once this change is on `main`, any production run is the upgrade, for every namespace in its list. A run that only adds or withdraws a repository is one too. So the first production run after the merge waits for the Vite+ release, and a change that version 1 still needs runs before the merge. To withdraw a namespace in between, run `pnpm operator policy --namespace <namespace> --enabled off` ([Production deployment](../docs/e2e-plan.md#production-deployment)).
- **`pnpm operator upgrade`** applies the migration, checks that the database has it (section 9), updates the saved configuration, installs the new lifecycle rules, and deploys the Worker. It takes the compatibility date and flags from the template, and adds the read limit where the configuration has no setting for it. It keeps the operator's other settings: take `store`, `metadata`, `headers` and a `key` over 1 KiB out of `LIMITS` first, since it stops before the migration while they are there (section 8). To save the policies, run `status` before the upgrade, from the checkout that deployed version 1. A repository that the Deploy to Cloudflare button created has a template of its own, and its owner copies the date and the flags into it.
- **After the upgrade a push to any branch stores,** where version 1 took the registered branch only, and so does a pull request into any base where the namespace takes pull requests (section 4). A repository that wants only reviewed code to store limits its storing job with `on.push.branches` first.
- **Between the migration and the deployment** the old Worker runs on the new schema, for up to a minute when a run sets up several namespaces. A fetch and a download get `503`, which clients treat as a miss. A store gets `403`, because the branch that the old Worker compares with is gone, and the client doesn't send it again. A CI or production run looks up every repository and compares every namespace with the database before it migrates, and a production run also checks that `main` still points to its commit. A run that fails after the migration leaves the old Worker in this state until another run finishes, so start one at once.
- **Version 1 objects** leave a day or two after the upgrade, through the per-namespace lifecycle rules.
- **A revert can't go back past the migration.** Version 1 doesn't run on the new schema: its `setup` fails at its first `INSERT`, and the version 2 Worker stays deployed. The way back is to revert the change on `main`, delete production's D1 database, and run the workflow. Staging's database has to be deleted before the revert, since the revert's own run would fail on it. An operator without the workflow deletes the database and runs `setup` from a version 1 checkout. Version 1 then starts with an empty cache in a new database, without the limits, switches and purge records of the old one. The bucket can stay. [Migration 0004](../docs/e2e-plan.md#migration-0004-and-the-way-back) lists the steps.
- **Staging is one database, shared by `main` and every pull request.** A pull request's run that applies a migration changes the schema under `main`'s Worker. The staging workflow therefore compares `migrations/` at the pull request's commit with the directory on `main`. When they differ, it deploys to a Worker, a database and a bucket of the pull request's own, runs the deployed suite there with the pull request's token, and removes them. The comparison covers a pull request that is stacked on one with a migration: its own diff doesn't list the file, and its commit holds it. It also covers a branch that lacks a migration `main` has. A branch from before this version has scripts that can deploy to shared staging only, so its run stops before it deploys and asks for a merge of `main`.
- **The migration file changes in place until it merges.** A database that applied an earlier draft of it has to be recreated. Shared staging had applied one before the workflow had that rule, and its database was recreated on 2026-12-22.
- **On Cloudflare the final statements run on empty databases only:** each run of this pull request applies the migration to a new database. The local tests upgrade a version 1 database that holds policies, and an earlier draft with the same changes to the existing tables upgraded staging's. Shared staging is back on version 1's schema, and each run of `main` fills it. The merge's own run then upgrades that database before production does. The suite's entries expire within a day, so a run of `main`'s staging workflow shortly before the merge gives the migration cache rows to drop.

## 11. Costs and risks

Rows written and read per operation, measured in local workerd against a namespace of 20,000 entries, beside one other registered namespace and under the default `LIMITS`. The namespace has room for more entries and bytes except in the rows at a limit. A store's key holds no other entry. Its value is 2 KB, and a store of a 669 KB or a 4 MiB value reads and writes the same rows:

| Operation                                                           | D1 rows written | D1 rows read                                    |
| ------------------------------------------------------------------- | --------------- | ----------------------------------------------- |
| Store without a blob                                                | 3               | 19                                              |
| Upload of a blob                                                    | 1               | 15                                              |
| Store that takes a waiting blob                                     | 6               | 33                                              |
| Store that takes a waiting blob for a name the namespace holds      | 7               | 35                                              |
| Store that takes the newest of two uploads of a name                | 7               | 39                                              |
| Store that names a blob the namespace holds                         | 4               | 24                                              |
| Store that names a blob the namespace lacks (`404`)                 | 0               | 4                                               |
| Store that names a blob whose only upload is in flight (`404`)      | 0               | 4                                               |
| Store refused before it writes, its entry over a byte limit (`413`) | 0               | 2                                               |
| Store that drops an entry of its key, at 8 entries per key          | 6               | 39                                              |
| Store at the entry limit, which drops one entry                     | 6               | 40                                              |
| Store at the byte limit, which drops one entry                      | 6               | 145                                             |
| A store that reserves, under a lowered `LIMITS.unreserved`          | 2 more          | 10 to 25 more                                   |
| A dropped entry whose blob leaves with it                           | 2 more          | 6 more at the entry limit, 66 at the byte limit |
| Fetch of 1 key that returns 1 entry                                 | 0               | 4                                               |
| Fetch of 3 keys that returns 10 entries                             | 0               | 18                                              |
| Fetch of 16 keys that returns 128 entries                           | 0               | 162                                             |
| Fetch of 64 keys that hold 512 entries, 128 returned                | 0               | 164                                             |
| Fetch of 64 keys that returns 64 entries                            | 0               | 194                                             |
| Fetch of 64 keys that returns nothing                               | 0               | 66                                              |
| Recording a use of an entry                                         | 2               | 7                                               |
| The store that records a deployment near a limit                    | 1 more          | 1 more                                          |
| Cron run with nothing to do                                         | 0               | 7                                               |
| Cron run that removes 16 expired entries                            | 34              | 182                                             |
| The same, each entry with a blob of its own                         | 66, then 16     | 214, then about 70                              |
| Purge                                                               | 1               | 1                                               |

- **No count grows with what a namespace holds.** `test/quota.test.ts` runs each operation against 5,000 entries and fails when one passes its bound. An earlier draft of this change read the whole namespace on every store and the whole deployment on every Cron run, and a table measured on an empty database didn't show it.
- **A store with a new blob is two requests:** the upload and the store that takes its bytes, 7 written rows and 48 read between them whatever the value's length, and 3 R2 operations: a `put` each and the store's `head`.
- **A store reads 2 more rows for each entry its key holds.** Each row of `uploads`, a write in flight or a blob that waits for its store, adds 2 rows to what an upload reads and up to 2 to what a store reads: none for a store without a blob, 1 for one that names a blob the namespace holds, and 2 for one that takes a waiting blob. A store that reserves reads 2 more for each, or 1 more when it names a blob. A write that drops entries before it reserves reads 3 more for each in every round, and 4 in a round that drops for the namespace and for the deployment, or that follows another round and drops for the deployment.
- **Other registered namespaces cost rows too,** for the deployment's sums: 1 row each for a store, 2 for an upload and 3 for a store that reserves, or 1 when that one names a blob. Every round of the eviction after a publication reads 1 more for each when the namespace is full, and 3 when the deployment is. An upload in a deployment of 52 namespaces reads 115 rows where one beside a single other reads 15.
- **The counts are local workerd's `rows_read` and `rows_written`,** which include index rows. A D1 database on Cloudflare reported the same counts for the statements of an earlier draft: 1 row written for a row of `uploads`, and 3 for an entry with its index row and the counters. The statement that charges a publication, the trigger that uncharges an entry with its blob, and the statements of an upload and of a store that takes its bytes have been counted on local workerd only. Nobody has compared a day of traffic with a production bill. The request log's `d1_rows_read` and `d1_rows_written` leave out what a read writes after its response: 2 rows written and about 7 read for each recorded use, and the removal of a row whose object is gone. D1's own metrics include them.
- **D1 Free allows 5 million rows read and 100,000 written a day.** The allowance belongs to [the account](https://developers.cloudflare.com/d1/platform/pricing/), so every D1 database of the account spends it. Past either number, every D1 query fails until midnight UTC, fetches included.
- **Writes bound stores, and an entry is written twice: when it is stored and when it leaves.** A store without a blob writes 3 rows, whatever its value's length, and Cron's expiry of its entry 2, so a namespace in a steady state takes 20,000 such stores a day. An upload and the store that takes its blob write 7, and the expiry of the entry with its blob 5: 8,300 a day. In a full namespace every store drops an entry too, and those stores cost 7 and 14 rows: 14,000 and 7,100 a day. Where a deployment lowered `LIMITS.unreserved`, a store that reserves writes 2 rows more. Recorded uses spend the same allowance first.
- **Reads bound heavy fetches, and requests bound light ones.** A fetch reads 259 rows at most, with 64 keys that hold 129 entries between them, and 19,300 such fetches read the day's 5 million rows. Fetches of 3 keys read about 18 rows each, and 100,000 of them, the day's requests on Workers Free, read 1.8 million.
- **Reads need no token, so the read allowance is open to anyone.** Keys of a public repository can be computed by running its build. The read limit of section 3 slows one address down and doesn't keep the allowance safe. At 6,000 keys a minute, fetches of 16 keys that hold 8 entries each read about 60,000 rows a minute, so one address needs an hour and a half for the day's 5 million. Keys that hold nothing read about 6,000 rows a minute in fetches of 64 keys, and 12,000 in fetches of one. A reader with several addresses, or one that reaches several Cloudflare locations, has that much for each. An operator who needs a tighter bound lowers the limit, or adds a rate limiting rule on a custom domain. Each sampled request log and each Cron summary carries `d1_rows_read`, the number to watch.
- **The limit counts addresses, and people share them.** Developers behind one office or VPN address share one count per namespace, and so do the jobs of a self-hosted runner pool behind one NAT whose workflows ask for no token. Their runs past the limit take misses and run their tasks. Cloudflare's documentation advises against limits by address for that reason. Anonymous readers have no other identity to count.
- **Workers Free serves 100,000 requests a day for the whole account, and the read limit doesn't protect them.** Cloudflare counts [every request that reaches a Worker](https://developers.cloudflare.com/workers/platform/pricing/), whatever the Worker answers: the limit runs in the Worker, so a `429` is a request, and so is the `400` to a version 1 client. A namespace's own runs count too, one request for each fetch, blob download, upload and store, along with every other Worker of the account. Past the allowance Cloudflare answers with [error 1027](https://developers.cloudflare.com/workers/platform/limits/) in place of the Worker until midnight UTC, and clients take misses. One address inside the read limit spends the day's requests in 17 minutes with fetches of one key, and a sender that ignores the limit spends them as fast as it sends. Only a rule that Cloudflare applies before the Worker keeps a request out of the count, such as a rate limiting rule on a custom domain. Workers Paid has no daily limit and bills $0.30 per million requests past the 10 million a month it includes.
- **The read limit bounds one address, and matters most on Workers Paid.** On the Free plans a deployment that is read too much stops for the day with or without it: without the limit one address spends D1's reads with 19,300 fetches, and with it the same address spends the account's requests instead. Workers Paid has no daily allowance, so reads become a bill, and the limit bounds that bill for one source. A fetch reads one R2 object for each entry it returns, 128 at most, and 259 rows at most. One address at the limit reads at most 48,000 objects a minute at the default of 8 entries per key, with fetches of 16 keys that hold 8 entries each: 69 million R2 reads a day, about $25 at [$0.36 per million](https://developers.cloudflare.com/r2/pricing/). A namespace that keeps 16 entries per key doubles both. A sender without the limit is bound by its own rate alone. A `workers.dev` deployment can put no Cloudflare rule in front of the Worker, so the limit is the only bound it has.
- **Uses add writes that RFC 0003 didn't have:** two rows each time a use is recorded. A namespace with room records an entry that runs read every day once in 3.5 days: 20,000 such entries take about 11,400 of the 100,000 written rows a day. Near a limit the same entries are recorded daily and take 40,000. The 11,400 follow from the rule and the 2 measured rows. No deployment has run a week of traffic under it.
- **A store makes 2 D1 round trips:** the namespace's policy and the publication. A full namespace or deployment adds two per round of the eviction, and a store that reserves adds the reservation. An upload makes 2, whatever its size: the policy and the reservation. In a full namespace or deployment it makes one more per round, which drops entries and reserves at once, and so does a store that makes room before it reserves. A store that names a blob adds no D1 round trip, and one to R2 for each upload of the name it looks at.
- **A fetch makes one D1 round trip and one R2 read per entry,** up to 128. A Worker has at most [six connections waiting for response headers](https://developers.cloudflare.com/workers/platform/limits/) and queues the rest. A read stops counting once R2 has sent its headers.
- **R2's free allowance is a third bound, and R2 bills past it.** A month includes 10 GB, 1 million Class A operations and 10 million Class B. A store writes one object and an upload one, at any size: 16,600 stores with a new blob a day. The `head` of a store that follows an upload is a Class B operation, like a read. A fetch reads one object per entry it returns. At 10 reads a lookup, which a lookup of the shared cache RFC reaches with one full index list, the month covers 33,000 lookups a day: about what Workers Free's requests allow at three requests a lookup. Past the allowance R2 has no daily stop: it charges $4.50 per million writes and $0.36 per million reads. An anonymous reader that spends D1's daily reads on fetches of 16 keys with 8 entries each makes about 3.9 million R2 reads a day, about $39 a month on a deployment that pays for nothing else.
- **Workers Free allows 10 ms of CPU per request and per Cron run, and a request's CPU time follows the bytes that pass through its JS.** The requests of section 3 keep every body of a write and every value over 64 KiB out of JS.
  - **In local workerd,** by the sampled CPU of the isolate, a 64 MiB body that the runtime hands to R2 takes 10 to 34 ms. A store of a 2 KB value takes 1.9 ms and one of a 669 KB value 5 ms. Both run the same statements, their JS reads no byte of the value, and the sampler can count the wait for R2 as CPU. A fetch of one key with 8 entries of 669 KB takes 8 ms, and a fetch of 16 keys with 128 entries of 2 KB takes 12 ms. One key with 8 such entries takes 1.4 ms, so a fetch's CPU time grows with its number of values too. A fetch of one key that holds nothing takes 4.1 ms as the first request of a new isolate and 0.8 ms in a warm one. With 64 keys of 40 bytes it takes 4.8 and 1.0 ms.
  - **On Cloudflare,** the pull request that implements this RFC ([#111](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/pull/111)) deploys a Worker of its own in CI and reads the CPU time of the requests that the Worker's tail records. The numbers here come from twelve runs of the deployed suite on 2026-12-21 and 2026-12-22: eight for the commits `a316ae3` to `4c0e2b9`, and four for `4c90686` to `0ec817d`, whose Worker has the request's signal and hands each request's work to `ctx.waitUntil` (section 8). The runs sent 2,975 requests, and the tail recorded 1,000. An upload of a 64 MiB blob took 1 to 4 ms (23 recorded), the store of a 4 MiB value that names it 1 to 8 ms (18), and a fetch that returns a 4 MiB value 1 to 4 ms (19). A blob download took 0 to 5 ms whatever its size. At any size, an upload took at most 10 ms and a store at most 11 ms.
  - **Seven of the 1,000 took more than 10 ms,** six fetches and a store. Three came in the first eight runs, each a fetch within half a minute of its deployment's creation: one named 64 keys that hold nothing and took 12 ms, and two named one key and took 11 and 12 ms. The last four runs had one each, after their deployment had served for 30 seconds without a break: fetches of 11 and 16 ms in the check that fetches 40 keys and gets ten values back, a fetch of 12 ms in the check that names 64 absent keys at a time, and a store of a small value that took 11 ms. A new isolate is the likely cause, and Cloudflare can start one at any time, but the tail doesn't say which request was an isolate's first.
  - **The runs show no difference between keys bound as BLOBs and as text.** The first five measured a Worker that bound a fetch's keys as BLOBs (section 13). The other seven bind them as text, as the present Worker does. After their deployment's first half minute, three runs with BLOBs and all seven with text sent fetches of 64 keys of at most 47 bytes. With BLOBs the tail recorded about 24 of these fetches, 5 ms on average and 9 ms at most. With text it recorded about 46, 5 ms on average and 12 ms at most. For at least 30 seconds, two runs with BLOBs and two with text repeated a fetch of one key that holds an entry. The repeats took 1 and 1 ms at the median with BLOBs, and 2 and 1 ms with text. In local workerd that fetch takes 1.1 ms in a warm isolate with either binding.
  - **Not measured on Cloudflare:** the CPU time of a Cron run, what `ctx.waitUntil` and the request's signal (section 8) add to a request's CPU time, which the last four runs include and no run compares, and the requests the tail didn't record, about two in three. The tail reports whole milliseconds.
- **A client that doesn't read its answer holds memory.** A fetch keeps the values of at most 64 KiB, 8 MiB in all, until the client has read them or closes its connection. Its slot is free by then, the answer has no deadline, and reads need no token. In local workerd eight such clients held 64 MiB, half of the [128 MB](https://developers.cloudflare.com/workers/platform/limits/) that an isolate can use. The read limit admits more than that from one address in a minute.
- **Any reader keeps records alive,** up to the age limit. Reads need no token, so a client that fetches a namespace's keys once a day stops them from expiring. The namespace's limits still bound its storage, and least recently used entries still go when it is full.
- **The age limit costs a store per live entry per 90 days.** A namespace that keeps 20,000 entries in use stores about 220 of them again each day. Each costs the drop of the old entry, 4 written rows with Cron's delete of its `garbage` row, as much again when its blob aged out with it, and the new store, 3 to 7 rows with its upload: 7 to 15 in all, 1,600 to 3,300 of the day's 100,000. Each of those tasks runs once more in the 90 days.
- **An object that no row names stays for up to 90 days, outside the byte limits.** A recreated D1 database leaves every object of the old one. With the default budget of 8 GB held twice, R2 stores 6 GB past its free 10 GB until the old objects leave, about $0.11 a month at $0.0185 per GB. An operator who recreates the database can empty the bucket first.
- **A store's value is outside the byte limits until its entry exists.** R2 can hold more than `byte_limit` by the values of the stores in flight: at most 32 writes of 4 MiB at once per isolate. Only a writer with a valid token adds to it, and the eviction after each publication brings the namespace back, 4 rounds a store. Reserving costs a store of a longer value two written rows, 18 rows read when it has no blob and a D1 round trip (section 13). A deployment that lowers `LIMITS.unreserved` gets the bound back, except for a store that names a blob (section 6).
- **Published and reserved bytes together can pass a byte limit,** by at most what `uploads` reserves (section 6). A store that publishes beside an upload drops entries only until entries and blobs fit. Reservations fit the limit beside what was published when they were made, so the two together stay under twice `byte_limit`. The values of stores that reserve and name a blob come on top (section 6). The excess ends when stores take the waiting bytes or Cron removes them, 25 minutes after an upload started, at Cron's next run, for a blob that no store names.
- **A failed store can leave an object that no row names.** It deletes its value object when it fails, once its write to R2 has settled, except when it ended without D1's answer to the publication: the answer was lost, or the store's deadline passed or its client left first. The entry may exist then. Three more cases leave the object: the Worker stops between the R2 write and the delete, the delete fails, or the write never settles, so the delete is never sent. Those objects are at most 4 MiB each, no limit counts them, Cron can't find them, and R2 deletes them at the age limit. A D1 outage leaves one such object for every store that fails in it. The row that let Cron find them cost two written rows per store.
- **A failed upload holds its reservation for ten minutes or more,** until Cron removes its row, and so does a failed store that reserved. An uploaded blob that no store names holds its reservation for its 15 minute lease, counted from the start of the upload, and those ten minutes. In a full namespace that room comes from live entries: a burst of uploads of large blobs that fail, or that no store names, can push out entries that the same blobs would have pushed out with their stores.
- **A refusal can come after an R2 write.** A store that a guard refuses at its publication has written its value, and so has a store whose blob left after the first query found it (`404`). One with a row in `uploads` leaves the row and the object for Cron, and one without deletes the object after the answer. An upload whose namespace changed its policy or was purged while its bytes arrived answers `200` for a blob that no store takes, and Cron removes the object with the row. A body that ends before its stated length leaves no object.
- **A purged or expired entry holds its place until Cron removes it.** After a purge of a full namespace, the first stores each drop one purged entry.
- **A full namespace loses hits without an error.** RFC 0001 answered `503` when a namespace was full, which an operator sees in logs. Eviction is silent. `status` shows usage against limits.
- **Writers are trusted with every key.** Section 4 and the shared cache RFC's security model say what that means. This server adds no check on a key's branch.
- **Blob names aren't verified.** A writer can put any bytes under any name in its namespace. The client's hash check turns a wrong blob into a miss, and the next upload of the name, with its store, replaces it.

## 12. Differences from the shared cache RFC's reference server

The shared cache RFC describes this server in its "Server changes" section. This implementation differs in these places:

- **The write requests.** That text stores an entry with one `multipart/form-data` request: a `metadata` part `{ key, value, blob? }` and an optional `blob` part. This server takes the value as the body of `POST /store`, with the key and the blob's name in headers, and a new blob's bytes as the body of a `PUT /blob/{name}` before it (section 3). A multipart store gets `400` here. Section 13 says why. A client written to that draft can't store here: the shared cache RFC has to take these two requests first.
- **The fetch budget.** That text stops before a key that would pass the budget "unless that key is the first". This server stops unless the answer is still empty. With the literal rule, a fetch whose first key holds nothing and whose second key holds more than the budget would answer `404` for as long as the second key holds those entries.
- **The sweep.** That text has a daily sweep for entries unused for 7 days. This server's Cron runs every five minutes with a bounded batch, and a fetch hides an expired entry at once.
- **Deleting objects.** That text deletes an entry's value object in the transaction that drops the entry. R2 has no transaction with D1. This server queues the object and deletes it ten minutes later, and Cron's expiry deletes objects before rows.
- **A full deployment.** That text has no deployment-wide limit. This server keeps RFC 0001's, with the rule of section 6.
- **The entry limit.** That text drops entries when a namespace passes its "key or byte limit". This server counts entries.
- **A store refused for volume.** That text refuses no store for volume. This server refuses an upload, or a store without a blob that reserves, with `503 (capacity)` while other uploads hold the room that it needs. It also bounds the D1 queries of one request, so a write that still doesn't fit after 10 rounds of dropping entries gets the same answer (section 6).
- **Recency within a day.** That text calls entries used on the same day equally recent for eviction. This server orders them by recorded time, so a store ranks as the newest use (section 6).
- **Recording a use.** That text records a use at most once a day. This server records one when the recorded time is half a retention old, and when it is a day old, or a seventh of a shorter retention, in a namespace near a limit. An entry therefore exists for a retention and a half after its recorded use: the retention after its last use at least, as that text asks, and up to 10.5 days without a use at the default 7.
- **`401`.** That text answers `403` to every refused writer. This server answers `401` to a missing, malformed or expired token and `403` to a token the policy refuses, as RFC 0001 did.
- **Public repositories only.** This server refuses a token whose repository is private or internal. That text has no such rule.
- **Pushes to a merge queue's branch.** That text takes stores from pushes to any branch and refuses merge queue runs. This server also refuses a `push` to a `gh-readonly-queue/` branch, which is a merge queue run under another event (section 4).
- **The `closed` run of a merged pull request.** That text takes stores from pull requests whatever their base. GitHub signs this run with the base branch as its `ref`, and this server refuses it.
- **Writes at once.** That text says a store reserves about 10 MiB whatever its size and that an isolate admits two at a time. Here a write holds no buffer of its body, and an isolate admits 32 stores and uploads at once (section 8).
- **A limit on reads.** That text serves every read. This server answers `429` to an address past its limit on reads without a token, and takes a token on `fetch` and `blob` to leave a run outside the limit. A client that sends its token on stores only reads as an anonymous one.
- **Refusals.** A fetch body over 128 KiB is `413`, where that text lets a server stop reading keys. A repeated CBOR field in a fetch and a write without `Content-Length` (`411`) are refused. Unknown CBOR fields are ignored, as required.
- **Blob names** match the pattern of section 3. That text lets the client choose any string.
- **The age limit.** That text drops records by use alone and names a bucket lifecycle rule as the last backstop for abandoned uploads. Here the rule deletes every object at 90 days, or two days past a retention and a half where that is longer, so a record in constant use is stored again once in that time. A blob can't be shared by name in the two days before its object leaves.

## 13. Alternatives considered

- **Serving version 1 clients.** Section 3 says why not.
- **A fifth migration on top of `0004_partitions`.** An earlier draft of this change kept entries in partitions that the server derived from tokens. That migration never merged and no deployment applied it, so this RFC replaces it under the same number.
- **Deleting objects by lifecycle rule alone.** RFC 0001 could rely on age. With expiry by disuse the server deletes each object itself, when its record leaves, and the rule by age is the backstop.
- **An age limit of 30 days.** An earlier draft had it. A namespace that keeps 20,000 entries in use then stores about 670 of them again each day, 4,700 to 10,000 written rows of the day's 100,000, and 90 days cost a third of that. The shorter limit removed an object that no row names 60 days sooner.
- **No age limit.** An earlier draft had none, so that no live object left by age. An object that no row named then stayed for good, and no command listed such objects.
- **An operator command that sweeps the bucket.** It lists every object and reads every row that names one, about 40,000 rows for a full default namespace, and someone has to remember to run it.
- **A sweep in Cron.** Finding an object's row needs an index on object names, one or two more written rows per store, or a scan of every row per pass.
- **Renewing an object when its entry is used.** A copy in R2 resets an object's age. It costs a Class A operation per entry every 90 days, and an object that no row names is never renewed either way, so the rule would do the same work for more.
- **Hiding entries by the time of their store.** A column and a filter would hide an entry before R2 takes its object. The fetch already finds the object gone and drops the entry, without the column.
- **Recording every use.** One write per fetched entry per request would spend D1 Free's daily writes on reads.
- **Recording a use once a day in every namespace.** An earlier draft of this change did, as the shared cache RFC's reference server does: 2 written rows per entry and day, 40,000 of the 100,000 for 20,000 entries in use. A namespace with room needs the time for expiry alone.
- **Reading the deployment's usage on each fetch.** The sum tells a fetch whether the deployment is near a limit, for a row read per registered namespace on every fetch that returns an entry. The time a store records costs a fetch nothing, and one written row an hour while the deployment is near a limit.
- **`used_at` per key, in its own table.** It would save the writes for a key's other entries. Eviction and the per-key limit both order entries, so the time has to sit on the entry.
- **Keeping the deployment's counters.** Every store would write the deployment row, which serializes stores of all namespaces on one row. Summing at most 100 namespace rows costs a store 1 row read per namespace, or up to 3 when it reserves, and no writes.
- **Evicting across namespaces by recency.** It needs an index on `used_at` alone, which every use and every store would update.
- **Counting keys in `entry_limit`.** RFC 0003 did. The count needs a lookup per inserted and deleted row, one eviction statement can't know how many rows free a key, and the limit bounds neither D1 rows nor R2 objects.
- **Marking a purged namespace's entries as unused.** An earlier draft set `used_at` to 0 on every entry: one index row and one table row written per entry before Cron deleted anything, 40,000 rows for a default namespace on a 100,000 a day allowance.
- **Draining a deployment before `teardown` deletes it.** The same draft waited for Cron to remove every entry, at 16 a run. The database is deleted whole, and a lifecycle rule empties the bucket without a row written.
- **Queueing every value object in `garbage`.** Cron's expiry then writes 4 rows per entry: the entry, the counters, and a `garbage` row in and out. Entries that expired ten minutes ago need no second wait.
- **A `published` state on the upload.** An earlier draft marked the upload first and made every later statement of the publication depend on the mark: one written row per store. The inserted entry carries the same fact.
- **Charging a reservation to the namespace's counter.** An earlier draft did, through triggers on `uploads`: two written rows per write that reserves, one to add the charge and one to take it back. The writes in flight and the blobs that wait are few, and a write that checks a limit reads their rows.
- **A trigger on `blobs` that uncharges a deleted blob.** The same draft had one, so an entry that left with its blob wrote the counters' row twice: once for the entry and once for the blob. The trigger on `entries` uncharges both. The one statement that deletes a blob's row without an entry, for an object that R2 deleted, uncharges it by hand.
- **A trigger that charges each inserted row.** The same draft charged an entry through one trigger and its blob through another, so a store with a new blob wrote the counters' row twice. One statement of the publication charges both. A statement that inserts a row by hand now has to charge it too, which the tests and the deployed suite's fixtures do.
- **Reserving a store's value by default.** An earlier draft made a store of a value over 64 KiB reserve its length before it wrote. Measured in local workerd, the reservation cost such a store two written rows, 18 rows read and one D1 round trip: 5 written rows and 37 read where a store writes 3 and reads 19. Most compressed values are shorter than 64 KiB and would reserve nothing under either limit (section 8). The longer ones would spend written rows, of which D1 Free allows 100,000 a day, so `unreserved` defaults to the value limit, 4 MiB, and no store reserves. A value in flight is outside the byte limits, at most 32 writes of 4 MiB at once per isolate, and a failed store's object that the Worker couldn't delete stays until the age limit. A deployment that lowers `LIMITS.unreserved` gets both back (section 8).
- **An `uploads` row for every store.** A later draft gave a store that reserved nothing a row of its own, so that Cron found a failed store's object: two written rows and one D1 round trip per store, 5 written rows where a store now writes 3. A failed store deletes its own object instead, and the age limit removes what it couldn't.
- **Reserving for no write.** A burst of uploads of 64 MiB in flight could then take R2 far past a namespace's limit before a store took any of them.
- **Counting reservations in the eviction after a publication.** An earlier draft fitted published and reserved bytes together to the limits after each store. No entry that leaves frees a reserved byte. Measured in local workerd, with an upload reserving 950,000 bytes of a 1,000,000 byte limit, a store of 60,000 bytes dropped all 200 older entries, for 603 written rows and 2,653 read, and the namespace still didn't fit. The eviction fits what is published instead: the same store writes 3 rows and drops none, and the store that then takes the upload's bytes drops entries until the published bytes fit.
- **`413` for a store that `capacity` refuses.** `vp run` gives a store up on its first `413`, and tries one again after a `503` (section 6). `413` already answers a store larger than a byte limit, which no later try fits, and both cases of `capacity` clear by themselves: a store that fits a second later would be lost. The three extra tries of a `503` cost up to 3 requests and 3 times the rows of section 6, none of them written. `503` has a cost of its own: when three stores in a row fail all four tries, `vp run` skips its stores for 30 seconds, those that reserve nothing included, which the Worker takes whatever is in flight.
- **`429` for the same store.** `vp run` waits up to 10 seconds of a `429`'s `Retry-After`, and every store of the run waits with it.
- **Keeping a namespace's policy in the isolate for a store.** Every store reads the policy before it checks its token: 2 rows and one D1 round trip, measured in local workerd, of the 19 rows and 2 round trips of a store without a blob. An isolate that kept the row for 60 seconds would save them, and a refused store would read nothing. A store that names a blob would still ask D1 what the namespace has for it. Written rows bound stores, so a namespace in a steady state saves 40,000 read rows a day at most, under 1% of the 5 million that D1 Free allows, and nobody has measured the round trip's time on Cloudflare. A stale copy publishes nothing, since the reservation and the publication check the policy version and the switches themselves. It fails stores instead. `policy`, `bind` and `purge` each raise the version, so for up to 60 seconds after any of them, a raised limit included, a store that reaches an isolate with the old copy gets `503`: after it wrote its value, or at its reservation when it reserves. A pull request's store stays `403` for as long after the namespace turned pull requests on. Reading the row again on a mismatch or a refusal would hide the stale copy, at the cost of a second path through the reservation and the publication.
- **A token on every read.** It would bound reads by GitHub's own issuance. Pull requests from forks get no token and developers' machines have none, and the shared cache RFC has both read.
- **Reading every row of a fetch's keys.** An earlier draft's statement had no limit, and the Worker cut the answer: 642 rows read for 64 keys of 8 entries, to answer 128.
- **Sorting in SQLite, to cut on a key's newest rows.** `ORDER BY` reads every row of the keys before the limit applies, and a row more per entry: 1,154 rows for the same fetch.
- **A value of at most 4 KiB in its entry's D1 row.** An earlier draft stored such a value in `entries` and wrote no R2 object for it. Index entries of the shared cache RFC, about 2 KiB at most, would fit, and result values wouldn't: eight of them from the local caches of three projects measured 3 to 41 KB, 14 KB at the median. It was taken out again.
  - **What it saved.** A lookup of the shared cache RFC reads one full index list, then one result and its blob: 2 R2 reads where this server makes 10. A store that drops such an entry wrote 5 rows where it writes 6 and Cron a seventh. Every other store and every fetch read and wrote the same rows.
  - **D1 hands a statement's whole result to the Worker, and R2 streams an object.** A fetch held up to 1 MiB of its statement's values as hex text, and the 512 KiB of its answer until the client had read them. A client that reads slowly, or doesn't read, keeps that memory after the fetch gave its slot back, and reads need no token. Bounding it takes a memory budget for unread answers and a deadline for writing them. With values in R2 a fetch holds the values of at most 64 KiB that it reads whole, 8 MiB at most, and the runtime streams the others.
  - **The database grows by the values.** An entry took up to 4.7 KiB: 95 MB for 20,000 entries, of the 500 MB that D1 Free gives a database.
  - **A fetch decodes the values.** D1 answers a BLOB as an array of numbers, so the statement returned hex text. For 512 values of 4 KiB, Node 26 took 1.3 ms to parse the text and 1.2 ms to decode it, of the 10 ms of CPU that Workers Free allows a request.
  - **A value has two paths** in the store, the fetch, cleanup and the limits.
- **Limiting every read by address.** CI sends a cold run's lookups in one burst, and jobs of one repository can share a runner address, so a limit low enough to slow a reader down would cost CI its hits. With the token exemption the limit can sit below what CI sends.
- **Counting requests.** A fetch of 64 keys reads up to 259 rows and a fetch of one key reads 4. A limit in requests would have to assume the first for every fetch.
- **A rate limiting rule in front of the Worker.** WAF rules apply to a zone, so a `workers.dev` deployment has none, and a rule can't weigh a fetch by its keys or verify a token. An operator with a custom domain can still add one.
- **A Durable Object that counts.** It is the way to one strict count across Cloudflare's locations. Every anonymous read would pay a second request and a storage write for it.
- **One `multipart/form-data` request for a store.** The shared cache RFC's draft has it, and an earlier draft of this RFC took it: a `metadata` part with the key and the value in CBOR, and an optional `blob` part. The Worker's JS read every byte of such a body to find the parts, and the request's CPU time went to those bytes.
  - **On Cloudflare,** the pull request that implements this RFC deploys a Worker of its own in CI. That Worker's tail reported 20 to 30 ms of CPU per MiB of a store's request, and 1,369 to 2,085 ms for a store of a 64 MiB blob with a 4 MiB value. Workers Free allows 10 ms a request. A blob download took 1 to 2 ms whatever its size, because the runtime copies it and no JS reads it.
  - **In local workerd,** by the sampled CPU of the isolate, a 64 MiB body copied through a JS loop took 593 to 619 ms, and the same body read in blocks of 1 to 4 MiB took 433 to 502 ms. Handed to R2 by the runtime, it takes 10 to 34 ms.
- **One request that carries a value and its blob.** The Worker would read the value off the head of the body and hand the rest to R2. R2 refuses a body whose head JS read: the `put` fails with `This ReadableStream is disturbed`. Piping the rest of such a body to R2 cost 1.4 to 1.9 seconds of CPU for 64 MiB in local workerd, more than the JS loop. So a store with a new blob is two requests.
- **A presigned R2 URL for a blob** ([issue 49](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/issues/49)). The client would send the bytes to R2 itself, and the Worker would see none of them. Four things stand against it. The R2 binding can't sign a URL, so the Worker would hold S3 credentials, which the one-click deployment can't create. Cloudflare documents no way to bound the size of what a presigned `PUT` uploads. Local workerd has no S3 endpoint to test against. And a store would take two Worker requests besides the upload.
- **A statement that marks an upload finished.** An earlier draft ran one after the `put`. It set the blob's name on the upload's row and started the lease over: one written row and one D1 round trip per upload, and a guard that could refuse an upload whose bytes R2 already held. D1 Free allows 100,000 written rows a day, and R2 Free 10 million Class B operations a month. So the store's `head` is the cheaper place to learn that the bytes arrived: the row carries the name from its reservation, and R2 keeps no object of a `put` that ends early.
- **Leaving a name's older uploads to wait.** A store takes the newest upload of its blob's name whose bytes R2 holds. Left with their leases, the uploads that reserved before it would wait on, and the next store that named the blob would move the name to one of them: to older bytes. The publication ends their leases, for one written row each, and only when uploads of one name overlap. An upload that reserved later keeps its lease: its bytes are newer, and the next store takes them once R2 holds them.
- **A multipart upload for a blob over 5 MiB.** RFC 0001 buffered a blob in 5 MiB parts, since R2 takes a stream only with its length. Measured in local workerd, a store with a new blob made 2 R2 writes up to 5 MiB, then 5 at 10 MiB, 7 at 20, 11 at 40 and 16 at 64, each a Class A operation, plus one more written D1 row and one more D1 round trip to record the upload's ID. An upload and its store make one `put` each at every size.
  - **Memory:** a store over 5 MiB held two parts, 10 MiB, and an isolate admitted two stores at once. A `put` of the request's body holds none of it.
  - **Cleanup:** Cron aborted the multipart upload of a failed store, and kept the upload when the abort failed. R2 stores nothing of a `put` that ends early, so that step is gone.
  - **What the `put` needs:** the body's length before its first byte, which a write states in `Content-Length` (section 3).
- **Copying a fetch's values through JS.** An earlier draft read each value from R2 in chunks and wrote the chunks to the response, for 6 to 7 ms of CPU per MiB in local workerd. On Cloudflare a fetch that returned 4 MiB of values took 50 to 119 ms that way and takes 1 to 4 ms now. In local workerd a fetch of one key with 8 entries of 669 KB took 34 ms and takes 8 ms now, and a fetch of 16 keys with 128 entries of 2 KB took 27 ms and takes 12 ms now.
- **Binding a fetch's keys as BLOBs.** An earlier draft did, as RFC 0001 says. D1's API copies a bound buffer into an array of numbers, and the Worker turned each key into hex three times: to drop a repeated key, to name the rows, and to find a key's rows. In local workerd, by the sampled CPU of the isolate, a fetch of 64 keys that hold nothing took 1.2 ms with keys of 40 bytes and 6.6 ms with keys of 1 KiB, and 5.8 and 16 ms as the first request of a new isolate. With each key converted once, through a lookup table, and bound as text, the same fetches take 1.0 and 1.7 ms, and 4.8 and 6.5 ms as the first. The statements read and write the same rows by the same query plans. On Cloudflare the fetches of 64 keys named keys of at most 47 bytes, and the runs are too few to show a gain (section 11).
- **Piping every value of a fetch.** Each piped object costs a turn of the runtime's pipe, which outweighs the copy of a few KiB: 128 values of 2 KiB took 13 to 24 ms of CPU piped in local workerd. A fetch reads a value of at most 64 KiB whole (section 3).
- **Admitting writes by the bytes they hold.** A Worker that reads a body in JS has to bound its buffers: by a budget of bytes per isolate, or by leases that follow each buffer as it grows, as a deployment's own copy does ([issue 48](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/issues/48)). A write here holds no buffer of its body, so a count bounds what an isolate holds open (section 8).
- **A budget share for pull requests.** The shared cache RFC rejects it: least recently used entries go first, and the default branch's runs keep reading theirs.
- **Content-addressed blobs that the server verifies.** The Worker's JS would read and hash up to 64 MiB per upload, the CPU time that the requests of section 3 avoid. The client checks each download instead.

## 14. Open questions

- **The default `entry_limit`.** It is 20,000 entries per namespace and per deployment. The shared cache RFC expects operators to raise it, and nobody has measured how many entries a repository holds under the new client.
- **How far a namespace passes its byte limit in practice.** The bounds are what `uploads` reserves, until stores take the waiting bytes or Cron removes them (section 6), and the values of the stores in flight, 32 writes of 4 MiB at once per isolate (section 8). Nobody has measured what the uploads and stores of a CI run hold at once, or how many objects its failed stores leave until the age limit.
- **The 6,000 keys a minute for anonymous reads.** Nobody has measured what a developer's cold run or a fork's pull request reads under the new client. The number is a guess from the shared cache RFC's lookup shape.
- **Reads of a workflow that asks for no token.** A job without `id-token: write` reads as an anonymous one, and so does every job until `vp run` sends its token on fetches.
- **Whether to keep the per-namespace rules for version 1 objects** after those objects are gone. They delete nothing from then on.
- **The 90 days.** A shorter limit removes stray objects sooner and stores records in constant use more often. Nobody has measured how many entries of a repository live past 30 or 90 days, so the rows that the longer limit saves are an upper bound.
- **The 16 entries a Cron run expires on `free`.** With the default limits the batch keeps up (section 7). A deployment with a retention under 2.9 days, or an entry limit over 48,384, can have more to expire than 16 a run removes, and the operator has no setting for the batch: the profile fixes it. Nobody has measured a Cron run's CPU time against the 10 ms that Workers Free allows it.
- **A namespace that takes pushes from protected branches only.** GitHub's discovery document lists a `ref_protected` claim. A namespace switch could admit only `push` tokens that carry it as `true`, with no branch list. Nobody has checked the claim on a real token yet, and the shared cache RFC wants pushes to any branch to store, so the mode would be opt-in.
- **Fetches past the CPU allowance on Workers Free.** Six of the 594 fetches that the tail recorded took 11 to 16 ms of CPU, over the 10 ms that Workers Free allows, and so did a store, with 11 ms (section 11). Cloudflare documents [some flexibility](https://developers.cloudflare.com/workers/platform/limits/#cpu-time) in each isolate for a Worker that passes the limit now and then, and ends the requests of one that passes it consistently. An isolate's first request takes longer in local workerd, and a Worker with little traffic may start a new isolate for many of its requests. A fetch that returns 128 entries takes 12 ms in local workerd, and no run sent one on Cloudflare. Nobody has measured how many requests pass the limit on a deployment that serves a repository's builds.
