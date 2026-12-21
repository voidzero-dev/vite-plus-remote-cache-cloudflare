# RFC: Protocol version 2

Status: Draft design.

Updated: 2026-12-20. This RFC is the server's half of the shared cache RFC ([vite-task#1115](https://github.com/voidzero-dev/vite-task/pull/1115)), which defines the client, the keys and the HTTP API. It says how this Worker, its D1 schema, its R2 bucket and its operator implement that API. It replaces the fetch, store, retention and cleanup design of [RFC 0001](0001-remote-cache.md) and [RFC 0003](0003-several-entries-per-key.md). RFC 0001's token verification, public reads, limits on request sizes and operator model stay. Where the two documents differ on the API, the shared cache RFC wins and this one is out of date.

## 1. Motivation

The shared cache RFC moves three things into the client that this server did or planned to do:

- **Lineage sits in the key.** A run writes keys that end in its branch, and reads the keys of its branch, its base and the default branch. The server sees opaque bytes and knows no branch or pull request. Per pull request scopes on the server ([#16](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/issues/16)) are no longer needed.
- **Fallback lookups are gone.** No request carries `secondary_key`, and the server keeps no associations.
- **The client names blobs.** It names an archive by the SHA-256 of its bytes, so one archive is one blob whichever keys' entries name it.

That client needs four things from a server, and this RFC supplies them:

- a fetch that reads several keys, since one lookup reads a record under each lineage
- blobs kept apart from entries, under the names stores give them, so a store can name a blob without uploading it
- stores from pushes to any branch, and from pull requests whatever their base
- records that leave when nobody reads them, in place of records that leave a fixed time after their store

## 2. Changes

| Area             | RFC 0001 and RFC 0003                                  | This RFC                                                                                                                                  |
| ---------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Fetch request    | `{ key, secondary_key }`                               | `{ keys: [bytes] }`, up to 64 read                                                                                                        |
| Fetch response   | `{ kind: "exact", entries }` or `{ kind: "fallback" }` | `{ results: [{ key, entries: [{ value, blob }] }] }`                                                                                      |
| Store metadata   | `{ key, secondary_key, value }`                        | `{ key, value, blob? }`                                                                                                                   |
| Store response   | `{ blob_id }`                                          | `{}`                                                                                                                                      |
| Blob             | one per entry, named by the server                     | named by the store, shared by every entry that names it                                                                                   |
| Key limit        | 16 KiB                                                 | 1 KiB                                                                                                                                     |
| Protocol header  | none                                                   | `VP-Remote-Cache-Protocol: 2` on every request and response                                                                               |
| Unknown fields   | refused                                                | ignored                                                                                                                                   |
| Version 1 client | served                                                 | refused with `400` and a message                                                                                                          |
| Writers          | pushes to the registered branch; pull requests opt in  | pushes to any branch but a merge queue's; pull requests opt in, whatever their base                                                       |
| Expiry           | the retention after the store                          | the retention after the last use at least, a retention and a half after the last recorded one                                             |
| A full namespace | refuses stores with `503`                              | drops its least recently used entries                                                                                                     |
| Entries per key  | the newest N                                           | the N most recently used                                                                                                                  |
| `entry_limit`    | counts keys                                            | counts entries                                                                                                                            |
| A lost value     | fails the fetch with `503`                             | the entry is left out and removed                                                                                                         |
| No length        | a store reserves the store limit                       | `411`                                                                                                                                     |
| Store body       | parts in either order, any multipart ending            | metadata first; a blob is the last part, followed by the closing delimiter and one CRLF                                                   |
| Blob write       | a buffered `put`, or a multipart upload in 5 MiB parts | one `put` at any size, sent as the bytes arrive                                                                                           |
| Reads            | unlimited                                              | 6,000 keys a minute per address, unless a token of the repository                                                                         |
| Stores at once   | 2 per isolate                                          | 40 MiB of buffers per isolate, at most 32 stores: 4 at every limit                                                                        |
| Associations     | one per secondary key                                  | removed                                                                                                                                   |
| R2 lifecycle     | deletes every object at the retention plus two days    | deletes an object at 90 days, or later for a retention of 59 days or more; aborts unfinished multipart uploads; deletes version 1 objects |
| Data             |                                                        | cleared; no data migration                                                                                                                |

## 3. HTTP API

The endpoint is `https://<host>/projects/<namespace>`, as before.

```text
POST {endpoint}/fetch     application/cbor   { keys: [bytes] }
  200   { results: [{ key: bytes, entries: [{ value: bytes, blob: string | null }] }] }
  404   no key read holds an entry
  429   the address is past its limit on reads without a token

POST {endpoint}/store     multipart/form-data: metadata { key: bytes, value: bytes, blob?: string }, optional blob part
  200   {}
  403   the write policy refuses the writer
  404   `blob` named without bytes, and the namespace holds no such blob
  411   no Content-Length

GET  {endpoint}/blob/{blob}
  200   raw bytes
  404   gone or unknown
  429   the address is past its limit on reads without a token
```

### Fetch

- **`keys`** holds one key or more, the ones the client wants most first. The Worker reads the first 64 distinct keys. It checks the rest for type and size and reads none of them.
- **`results`** has one item per key that holds live entries, in the order of `keys`. A key's entries come newest first, at most `entries_per_key` of them. A key without entries has no item.
- **One statement reads the keys,** so the answer comes from one SQLite snapshot. It reads them in the request's order and stops after 129 rows, one more than an answer holds: the row that shows that the next key doesn't fit. It reads one row for each entry it returns, two more for each key that holds any, and one for a key that holds none: 259 rows at most, and the expired rows of those keys that Cron hasn't removed. The Worker sorts a key's entries: sorting in SQLite reads a row more per entry, and reads every row before the limit applies. A statement that fails is a `503` for the whole request.
- **The answer has a budget:** 8 MiB of values and 128 entries. The Worker knows each value's size from its row. It adds keys in order and stops before a key whose entries would take the answer past either bound. The first key that holds entries is always answered, whatever its size. A key left out has no item, and the answer doesn't say where the Worker stopped.
- **A key can hold more rows than it answers with,** after its namespace lowered `entries_per_key`, until a store trims the key or the surplus expires. The 129 rows count every row, so a fetch of such keys can answer fewer keys than its budget allows. A key it left out answers a fetch that names it first.
- **An entry whose value object R2 no longer holds is left out,** like one that expired. The Worker reads every object before it sends the status. It answers with the other entries and keys, `404` when none is left, and deletes the entry's row after the response. RFC 0001 failed the whole fetch with `503`, and every fetch that named the key kept failing until the entry expired.
- **An object of another size, or a read that fails, is `503` for the whole fetch.** The first is a fault to look at, and the second may pass on a retry.
- **The response streams.** The Worker writes the CBOR framing itself and copies each value from R2, so its memory doesn't grow with the answer. `Content-Length` is exact.
- **A fetch needs no token** and no `getScope` round trip: the statement that reads the entries also checks that the namespace and the deployment are enabled. A fetch that carries a token of the repository is outside the [read limit](#read-limit).

### Store

The two parts are RFC 0001's. The metadata gains an optional `blob`, a name:

| `blob` | Blob part | Result                                                                                        |
| ------ | --------- | --------------------------------------------------------------------------------------------- |
| name   | bytes     | The bytes are stored under the name and replace what the name held. The entry names the blob. |
| name   | none      | The entry names a blob the namespace holds. `404` when it holds none.                         |
| absent | none      | An entry without a blob.                                                                      |
| absent | bytes     | `400`.                                                                                        |

- **A store states its length.** A request without `Content-Length` gets `411`. The length decides whether a store reserves room and how much (section 5). RFC 0001 reserved the whole store limit, 72 MiB, for a request without one: a full namespace dropped that much to admit it. `vp run` sends the length. Cloudflare's edge is reported to buffer a body sent without a length and to add the header before the Worker runs, which its documentation doesn't say. If so, no request through the edge gets this `411`, and the rule guards requests that reach the Worker another way.
- **The metadata part comes first, and a blob part before it is `400`.** RFC 0001 took the parts in either order, and reserved before it read a blob that came first. The Worker now decodes the metadata before it writes the store's row, so a `404` for a blob the namespace lacks, a `400` for bytes without a name and a `413` for a blob over its limit cost no row and no object. A store of at most 64 KiB has no row, and learns that the namespace lacks the blob at its publication: its `404` comes after it wrote its value, and it deletes that object after the answer (section 5).
- **A blob part is the last part, and the body ends right after its bytes with the closing delimiter and one CRLF.** R2 takes a stream only with its length, and a multipart part states none. The Worker computes it when the part starts: the request's `Content-Length`, less the offset of the blob's first byte, less the `boundary.length + 8` bytes of `\r\n--boundary--\r\n`. A body that ends another way (no CRLF, padding after the delimiter, an epilogue) holds a blob of another length, and the store is `400`. RFC 0001 took those endings. `vp run` builds its body with reqwest's multipart form, which writes the parts in the order given and ends this way. A store without a blob part keeps every ending that multipart allows.
- **A name** matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`: what a URL path segment carries without escaping. The client's names are `sha256-` and 64 hex digits. The Worker doesn't hash the bytes or compare them with the name. The client checks each download against the hash its result records.
- **A name belongs to one namespace.** Two namespaces that store the same archive hold it twice.
- **A store adds an entry.** It never replaces the key's other entries. Concurrent stores to one key are all kept, within N.
- **The answer is an empty CBOR map.** A later version can add fields to it.

### Blob

`GET /blob/{blob}` looks the name up in the namespace and streams the object. It needs no token. A name that no entry names any more answers `404`, and so does a blob whose R2 object is missing. The row of such a blob goes after the response (section 6).

### Read limit

Reads need no token, and one fetch can read 259 D1 rows and 128 R2 objects. RFC 0001 and RFC 0003 limited no request rate. This server counts the reads that don't say where they come from, and leaves CI's alone.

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
- **The Worker ignores request fields it doesn't know,** in a fetch and in a store's metadata, nested up to 16 levels. A duplicate of a field it does know is still `400`.

### Errors

Other errors keep RFC 0001's plain text bodies and codes. `411` is new, with the body `Length required`, and so is `429`, with the body `Too many requests` and `Retry-After: 60`. `503` carries `Retry-After: 60` and names its cause in parentheses. Two causes are new: `capacity` and `publication_guard` (section 6).

## 4. Write policy

Token verification is RFC 0001's: the fixed issuer and JWKS, the audience equal to the endpoint, the repository and owner IDs of the namespace, a public repository, and the time claims. The event then decides:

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
- **Merge queue runs don't store,** whichever event starts them. GitHub signs `event_name` `merge_group` for a workflow that runs on that event. A workflow that runs on `push` with no branch filter runs for the queue's branch too, `gh-readonly-queue/<base>/pr-<number>-<commit>`, and its token is a push to a branch. Its client would store under that branch's name, which exists for one merge group and whose keys no run reads: 5 written rows for an entry without a blob, from its store to its expiry, and up to 12 with one. The policy refuses a `push` whose `ref` starts with `refs/heads/gh-readonly-queue/`. That is its one rule about a branch's name, and it follows GitHub's naming: a queue branch under another prefix would store again. The shared cache RFC's client stops storing for the run after the `403`, so a refused run costs one request and 2 rows read.
- **A policy change stops uploads in flight,** as before: `policy_version` is checked when a store reserves and again when it publishes.

## 5. Storage

Migration `0004_protocol_version_2` drops `generations`, `entries`, `associations` and `maintenance`, adds `scopes.purged_at` and `deployment.near_limit_at`, and creates five tables.

### Tables

The diagram shows the tables, their keys and the columns that tie them together. `PK` marks primary-key columns, and several marked columns form one composite key. A solid line is a declared foreign key. A dashed line is a reference by value that the store and the triggers keep. The four columns marked "R2 object" hold object names: the next diagram follows them into the bucket.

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
        INTEGER lease_until
        INTEGER charged_bytes "the request's length"
        TEXT value_object "R2 object"
        TEXT blob_object "R2 object"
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
- **`uploads` is a store in flight that reserved room,** one row per request longer than 64 KiB, deleted at publication. `charged_bytes` is the request's length. A shorter request has no row.
- **`entries` holds a key's entries,** numbered by `seq`. An entry names its blob by `(scope_id, blob)`, or has none.
- **`blobs` maps a name to an object.** A blob has one entry or more, and leaves with the last one.
- **`garbage` and `cleanup` refer to no table.** `garbage` holds the names of R2 objects that no other row names any more. `cleanup` is one row, a switch for Cron.
- **`scopes.charged_bytes` and `scopes.entry_count`** equal what the namespace's entries and blobs hold. A publication charges what its store adds, and the trigger on `entries` uncharges what leaves. `deployment` is one row, and its limits bound the sum over `scopes`.

### R2 objects

A store writes a value object and, when it sends blob bytes, a blob object, both under its own upload ID. No object is ever rewritten. The diagram shows two entries after two stores. The first store sent a blob. The second named the same blob without bytes, so it wrote a value object only.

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
        V1["v2_/namespace/upload-1/value"]
        O["v2_/namespace/upload-1/blob"]
        V2["v2_/namespace/upload-2/value"]
    end
    E1 -->|value_object| V1
    B -->|object| O
    E2 -->|value_object| V2
```

- **An entry owns its value object.** One row, one object.
- **Entries share a blob by its name.** The `blobs` row names the object, so a blob's bytes are stored once per namespace however many entries name it.
- **New bytes for a name go to a new object.** The `blobs` row then moves to it, and the old object is deleted later.

A row names an object at every moment but one, so cleanup finds it from D1 alone. The exception is the object of a store of at most 64 KiB, between its R2 write and its publication:

```mermaid
flowchart LR
    W["Written<br/>named by an uploads row,<br/>or by no row yet"]
    L["Live<br/>named by an entries or blobs row"]
    Q["Waiting<br/>named by a garbage row"]
    X(["Deleted from R2"])
    W -->|"publication"| L
    L -->|"its row is dropped"| Q
    Q -->|"Cron, ten minutes later"| X
    W -.->|"the store failed"| X
    L -.->|"Cron's expiry"| X
    L -.->|"R2, at the age limit"| X
```

- **Written.** For a request longer than 64 KiB the `uploads` row exists before either object, with both names. When the store fails, Cron deletes the objects ten minutes after the lease ended.
- **Written, by no row yet.** A store of at most 64 KiB writes its objects before its first row, the entry. When it fails and knows that it published nothing, it deletes them itself, once its own writes to R2 have settled. When it can't know, when the delete fails, or when the Worker stops between the R2 write and the delete, the objects stay until the age limit: at most 64 KiB each, in no count.
- **Live.** Publication hands the value object to the entry and the blob object to the `blobs` row, in the transaction that deletes the `uploads` row of a store that has one.
- **Waiting.** When a store drops an entry, a blob leaves with its last entry, or a blob's name moves to new bytes, a trigger puts the object's name in `garbage`. A fetch or a download that selected the object a moment earlier can still finish.
- **Cron's expiry skips the wait for value objects.** No fetch has selected an entry in the ten minutes since it went, so Cron deletes the value objects itself, then the rows (section 7).
- **R2 deletes every object at its age limit,** whatever names it: 90 days after its creation, or two days past a retention and a half where that is longer (section 6). The Worker drops the row of an object it finds gone.

### Schema

```sql
ALTER TABLE scopes ADD COLUMN purged_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE deployment ADD COLUMN near_limit_at INTEGER NOT NULL DEFAULT 0;
CREATE TABLE uploads (
  upload_id TEXT PRIMARY KEY,
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  policy_version INTEGER NOT NULL,
  token_exp INTEGER NOT NULL,
  lease_until INTEGER NOT NULL,
  value_object TEXT NOT NULL,
  blob_object TEXT NOT NULL,
  charged_bytes INTEGER NOT NULL CHECK (charged_bytes >= 0)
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

- **`uploads`** is a store in flight that reserved room: a request longer than 64 KiB. Its row exists before the store writes an R2 object, so cleanup finds every object such a store left when it failed. A shorter store has no row here, and deletes its own objects when it fails. It replaces the `pending` state of a generation, and has no state of its own: a row is a store that hasn't published. The table has no rowid: with one, every store wrote a second row for the primary key's index.
- **`entries`** has one row per entry. `seq` numbers a key's stores, so the newest sort first within one second. `used_at` is the time of the store, then of the last recorded use.
- **`blobs`** maps a name to the R2 object that holds its bytes. New bytes for a name are written to a new object, and the row then moves to it. A reader gets the old bytes or the new ones. `stored_at` is the time of the store that sent the bytes.
- **`entries.blob` has no foreign key.** The publication and the triggers keep an entry's blob in place. With the key declared, SQLite checked every deleted blob against its namespace's entries, and the index it picked for that check read every one of them.
- **`garbage`** lists R2 objects that no row names any more, with the time after which Cron may delete them.
- **`cleanup`** holds one row, a switch that Cron sets around the deletes of section 7.
- **`scopes.purged_at`** is the time of the namespace's last purge, 0 without one.
- **`deployment.near_limit_at`** is the last time a store found the deployment at four fifths of one of its limits, to the hour, and 0 before the first. Fetches read it to decide how often to record a use (section 6).

**Existence is a condition on two times.** An entry exists for readers while `used_at > max(now - kept, purged_at)`, where `kept` is a retention and a half (section 6), and a blob while `stored_at > purged_at`. A fetch, the recording of a use, a blob download and a store that names a blob without bytes all apply it. A row that fails it is gone for readers whether or not Cron removed it. A longer retention changes the condition, and brings back the rows that Cron hasn't removed yet (section 9). A store records `max(now, purged_at + 1)` for what it adds, so a store in the second of a purge is visible.

**Object names.** A store writes `v2_/<namespace>/<upload id>/value` and, with bytes, `v2_/<namespace>/<upload id>/blob`. Object names are never reused. A namespace's name can't contain `_`, so no object of this version sits under a prefix that a version 1 object uses (`<namespace>/`).

**A publication charges, and one trigger uncharges.** `scopes.charged_bytes` is the sum of the namespace's entries' values and its blobs, and `scopes.entry_count` the number of its entries. A blob that eight entries name is charged once.

- **The publication charges what its store adds in one statement:** the entry, its value, and the bytes sent for its blob, less the bytes that the name held before. That is one written row. A trigger on each insert wrote the counters once for the entry and once more for the blob.
- **The trigger on `entries` uncharges what leaves,** because entries leave through many statements: a store past N, a full namespace, a fetch that found no value object, Cron. It uncharges the entry, its value, and the blob's bytes when the blob leaves with it. That is one written row. A second trigger, on `blobs`, wrote the counters once more for the blob.
- **A reservation is charged to no counter.** A store that checks a limit adds the `charged_bytes` of the rows of `uploads` to the counters. It reads a row per store in flight. A charge in the counter was two written rows per store, one to add it and one to take it back.
- **A statement that inserts an entry or a blob by hand charges the namespace itself.** The tests and the deployed suite's fixtures do.
- **A statement that deletes a blob's row uncharges the blob itself.** The Worker has one: a download that finds its object gone removes the row and uncharges it in one batch (section 6).

**Every way an entry leaves runs one trigger.** `release_entry` fires after a row of `entries` is deleted. It uncharges the value, and the blob's bytes when no other entry names the blob. It queues the value object in `garbage` and deletes that blob, whose own trigger queues the blob's object. A store past N, a full namespace, a fetch that found no value object and Cron's expiry are all a `DELETE FROM entries`. Cron deletes the value objects itself first and tells the trigger so (section 7).

**The deployment keeps no counters.** Its usage is the sum over `scopes`, at most 100 rows. Every store reads it: 3 rows per registered namespace. RFC 0001 updated a deployment row on every store.

### A store, step by step

A request longer than 64 KiB (`LIMITS.unreserved`) reserves room before it writes. A shorter one starts at step 2 and has no row in `uploads`.

1. **Reserve.** One batch inserts the `uploads` row if the policy still holds. The row holds the request's `Content-Length`, which must fit the namespace and the deployment beside what they hold and what the other stores in flight reserved. When it doesn't fit, section 6 makes room. The store inserts the row when it is about to write its first object. A store that names a blob without bytes does so only if the namespace holds the blob and the blob is young enough to share (section 6).
2. **Write.** The value goes to R2 with one `put`, and a blob with one more, whatever its size: the Worker passes R2 a stream of the length it computed (section 3) and copies the part into it as the bytes arrive. A store that fails or stops while its blob arrives leaves no blob object, since R2 keeps nothing of a write that ends before its stated length. A part that runs past the computed length is at most two bytes longer, and can leave an object when R2 had the stated bytes before the extra ones came: the store is `400`, and the object leaves with the failed store's value (section 7).
3. **Publish.** One batch, which D1 runs as one transaction:
   - insert the entry with the key's next `seq`, if the store may still publish and, for a store that names a blob without bytes, the namespace holds the blob
   - charge the namespace's counters for the entry and for the bytes of its blob
   - with bytes, insert the blob's row or move it to the new object
   - delete the key's entries beyond its `entries_per_key` most recently used
   - delete the upload, when the store has one, which releases what it reserved
4. **A store may publish** while the policy is the one it started under and its token is valid. A store with an upload proves it by its row: the lease and the token's expiry in it, and the policy version it reserved under. A store without one carries the policy version that the request read and its token's expiry, and the first statement compares both with the database.
5. **A guard that fails changes nothing:** every later statement in the batch acts only if the first one inserted the entry, which it finds by the store's value object. No statement marks the upload as published first. That mark was a written row per store. The store answers `404` when the named blob is missing and `503 (publication_guard)` otherwise.
6. **A store that reserved and fails** ends its lease. Cron removes its row and its objects after the grace period.
7. **A store of at most 64 KiB that fails** has no row for Cron to find. It deletes its objects itself, after it answered, when it knows that it published nothing: it failed before the publication, or D1 answered that a guard refused it. The delete waits until the store's writes to R2 have settled. A deadline or a cancelled request ends the store while a write is still on its way, and R2 keeps the last write to complete: a delete sent first would find nothing, and the write would then leave its object. When D1's answer is lost the entry may exist, so the objects stay, and R2 deletes them at the age limit (section 6).

A store that names a blob without bytes checks the blob and inserts its entry in the same transaction that a drop would delete the blob in. It either keeps the blob alive or gets `404`. A store of at most 64 KiB learns that `404` at its publication, after it wrote its value.

## 6. Dropping records

| Rule              | This server                                                                                  |
| ----------------- | -------------------------------------------------------------------------------------------- |
| A use             | A fetch that returns the entry                                                               |
| Recording a use   | When the recorded time is half a retention old, or a day old near a limit                    |
| Expiry            | A retention and a half after the recorded use: 7 to 10.5 days after the last use by default  |
| Entries per key   | `entries_per_key`, 8 by default, at most 16. A store keeps the key's most recently used ones |
| Entries           | `entry_limit` counts entries, 20,000 by default for a namespace and for the deployment       |
| A full namespace  | Its least recently used entries go until the store fits, 25,936 at most for one store        |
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
- **Every object has an age limit.** A bucket lifecycle rule per namespace deletes its objects 90 days after their creation, or two days past a retention and a half where that is longer: from a retention of 59 days. RFC 0001 had such a rule at the retention plus two days, and an earlier draft of this RFC had none: an entry lives as long as runs read it, so a rule by age also takes objects that are in use. The rule is back as the backstop for objects that no row names. Cron finds an object through its row, so an object without one would stay for good: after a D1 database is restored or recreated, after a row is edited by hand, or after a defect.
- **The Worker repairs what the rule takes.** A fetch that finds a value object gone leaves the entry out and deletes its row (section 3). A download that finds a blob's object gone answers `404` and deletes the blob's row after the response, unless the row names newer bytes by then. The client takes both as a miss, runs the task and stores the result, with the blob's bytes. Entries that name the blob keep its name and read the new bytes.
- **An entry in constant use is stored again every 90 days.** Its task runs once more in that time. An entry that no fetch asks for after R2 took its object expires by disuse, within the retention, and counts against the limits until then.
- **A store shares a blob by name until two days before R2 deletes its object:** for 88 days after the blob's bytes were stored, or for a retention and a half where that is longer. After that the store gets `404`, as for a blob the namespace doesn't hold, and the next store that carries the bytes makes the blob new. A download is served for as long as R2 holds the object.
- **"Least recently used" goes by the recorded time,** which lags the last use by up to a day in a namespace near a limit. Among entries stored or recorded within one day, the order is the order of those writes: an entry that every run has read since yesterday's record ranks as older than one stored an hour ago that nobody read. The shared cache RFC calls entries used on the same day equally recent. An exact order would cost a write per fetched entry. A namespace whose limits hold more than a day of new entries never drops inside that window, so set `entry_limit` and `byte_limit` above what a day of stores adds.
- **The last fifth is the time a namespace has to bring its times up to date.** An entry fetched after its namespace passed four fifths has a recorded time at most a day behind its last use. An entry whose last fetch came before that keeps a time up to half a retention behind. A namespace that fills its last fifth within a day can therefore drop an entry that was used up to half a retention after the one it should have dropped. A fifth of the default limit is 4,000 entries.
- **A store never drops the entry it adds.** The per-key limit keeps the new entry, which holds the key's highest `seq`, and the most recently used of the others. The eviction after a publication leaves the new entry out too. Neither goes by the recorded time alone: stores within one second record the same time, and a clock that stepped back would rank the new entry last.
- **Making room for bytes** happens before the upload, for a store that reserves. When the reservation doesn't fit, the Worker deletes the namespace's least recently used entries until the freed bytes cover the shortfall, and tries again, up to 10 rounds. The first round reads the 16 least recently used entries, the next ones 64, 256, 1,024 and 4,096, and every later one 4,096, so a store that needs little reads little. Ten rounds read 25,936 entries, more than a namespace holds by default.
- **A blob's bytes count once.** An entry frees its value. It frees its blob too when no entry that stays names the blob, because a blob leaves with its last entry. Results copied across branches share one blob: counted for each of them, its bytes would end a round after one entry that frees its value alone.
- **A store of at most 64 KiB makes room after its publication.** It reserved nothing, so its bytes count from the moment its entry exists. If that takes the namespace or the deployment past a byte limit, the same rounds drop least recently used entries until it fits. Until then the namespace is over its limit by at most 64 KiB per such store.
- **Making room for entries** happens after the publication. One statement drops as many least recently used entries as the namespace is over its limit, one for a store into a full namespace. A namespace can hold one entry more than `entry_limit` per store in flight for a moment. If this eviction fails, the store has still succeeded, and the next store evicts.
- **Rows that are gone leave first.** An expired or purged entry that Cron hasn't removed still counts, and its recorded time is older than every live entry's.
- **A store runs at most 46 D1 queries,** with all 10 rounds used before the publication, the hourly record of a deployment near a limit, and 4 rounds after it. D1 Free allows [50 queries per invocation](https://developers.cloudflare.com/d1/platform/limits/), and a batch counts as one.
- **`413`** answers a store whose request is longer than 64 KiB and larger than the namespace's or the deployment's byte limit. No eviction could fit it.
- **`503 (capacity)`** answers a store that reserves, in two cases. Uploads in flight hold the room it needs: dropping every entry wouldn't make it fit, so the Worker drops none, and the answer clears when the uploads finish or their leases end. Or its 10 rounds dropped 25,936 entries and it still doesn't fit. That takes an `entry_limit` raised past the default, or a byte limit lowered far below what the namespace holds. The entries stay dropped, so the next store goes on from there.
  - **Both cases clear without a change to the store,** so the status is one that a client tries again. `vp run` today sends a store three more times after a `503`, at most 0.5, 1 and 2 seconds apart, and reads no `Retry-After`. A store that fails all four tries is not stored, and the next run that executes the task stores its result.
  - **With the default limits the first case takes 105 stores of 72 MiB in flight at once,** in one namespace or across the deployment, and one `vp run` sends 4 at a time.
  - **A store refused for uploads in flight reads 10 rows, and 2 more per upload in flight,** whatever the namespace holds, and writes none (measured in local workerd: 12 rows with 1 upload in flight, 18 with 4, 74 with 32).
- **Deployment limits.** When the namespaces together pass the deployment's byte or entry limit, the namespace that holds the most bytes in entries and blobs (or the most entries) drops entries, whichever namespace the store came from. Picking by recency across namespaces would need an index over every entry. Namespace limits that add up to less than the deployment's keep this rule from ever running. The defaults don't: a namespace and the deployment both default to 8 GB and 20,000 entries, so a deployment of several namespaces fills as a whole first, and its fullest namespace then pays for every namespace's stores. An operator who wants each repository bounded on its own lowers the namespaces' limits or raises the deployment's.
- **The grace period** covers a fetch or a download that selected an object just before its record was dropped. The bytes are uncharged when the record goes, so a namespace's R2 usage can exceed `charged_bytes` by what was dropped in the last ten minutes plus one Cron interval. The Worker holds R2's response for every object before it answers, inside its 15 second deadline, and streams the bodies afterwards with no deadline. A client that takes more than ten minutes to read an answer or a download relies on R2 finishing a read whose object is deleted meanwhile, which nobody has measured. If R2 doesn't, the body ends short and the client's read fails.

## 7. Cleanup

Cron runs every five minutes, as before, and does three jobs. Each is safe to repeat, and a failure in one doesn't stop the others.

1. **Expire.** Select up to `GC_BATCH_SIZE` entries that have been gone for ten minutes: last recorded as used a retention and a half and ten minutes ago, or stored before a purge that is ten minutes old. The namespaces that have such entries take turns, an entry each, the least recently used first: a namespace with a backlog doesn't hold back the others, and a namespace alone gets the whole batch. Delete their value objects in one R2 call, then their rows in one batch.
2. **Remove abandoned uploads.** Take up to `GC_BATCH_SIZE` uploads whose lease ended more than ten minutes ago. Delete both objects, delete the row. A delete that fails keeps the uploads and their reservations for the next run.
3. **Delete objects.** Delete up to 1,000 objects of `garbage` whose time has come, in one R2 call, then their rows.

**Expiry deletes objects before rows.** No fetch selected these entries in the last ten minutes, so their value objects need no further wait:

- **The batch sets `cleanup.objects_deleted` to 1, deletes the rows and sets it back to 0.** D1 runs a batch as one transaction. While the switch is 1, `release_entry` queues no `garbage` row for a value object. An expired entry leaves for 2 rows written, its own and its namespace's counters. Through `garbage` it took 4.
- **A blob still waits in `garbage`.** Its row serves downloads until its last entry's row is deleted, so its object gets the grace period from that moment.
- **A run that stops between the two steps** leaves rows whose objects are gone. No reader sees those rows, and the next run deletes them.
- **The delete names each row by namespace, key, `seq` and value object.** A key's `seq` comes back after its newest entry left, and a row that took a selected row's place keeps its object.

`GC_BATCH_SIZE` stays 16 on the `free` profile and 256 on `paid`. It bounds what a run reads and writes: 2 rows written per entry, 4 when its blob leaves with it, and 2 per run for the switch. A run with nothing to do writes nothing and reads 2 or 3 rows per namespace, 7 in a deployment of two: its statement starts from `scopes` and looks for each namespace's oldest entry through `entries_used`. A run that removes entries reads about 4 rows to select each one, however long the backlogs are. A run reads about 11 rows in all for each entry it removes, 13 when its blob leaves with it, and deleting the blob's `garbage` row in a later run writes one more.

At 16 entries a run, Cron expires 4,608 entries a day. With the default limits that is 2.4 times what can expire. An entry expires after a retention and a half without a recorded use, 10.5 days by default, so a deployment of 20,000 entries has 1,905 a day to expire at most. One that stores more than that reaches its entry limit first, and its stores drop entries before they expire. More than 4,608 entries a day can expire only with a retention under 2.9 days at the default entry limit, or with a deployment entry limit over 48,384 at the default retention. The entries past the batch then leave through stores: 4 written rows each where Cron's expiry writes 2, and 7 where it writes 5 for an entry that leaves with its blob, measured in local workerd with the delete of each `garbage` row counted.

The batch bounds the share of a day's written rows that Cron takes. Removing a backlog writes the same rows at any batch size, and the batch spreads them over days. A backlog comes from a purge, a shortened retention, or a day of many stores whose entries expire together. A purge of a namespace of 20,000 entries with a blob each writes about 100,000 rows, a whole day of D1 Free's. At 16 a run, Cron removes them in 4.3 days and writes at most 23,616 rows a day. At 64 a run it would take 1.1 days and write up to 92,736 rows a day, and once a day's written rows are spent, every D1 query fails until midnight UTC, fetches included (section 11). Until Cron removes them, no reader sees the entries, and their bytes still count toward the byte limits.

**R2 lifecycle.** The operator installs:

- one rule for the whole bucket that aborts unfinished multipart uploads after one day. This version starts none: the rule removes what a version 1 Worker left unfinished
- one rule per namespace, with prefix `v2_/<namespace>/`, that deletes its objects at their age limit (section 6): 90 days, or two days past a retention and a half where that is longer
- one rule per namespace, with prefix `<namespace>/`, that deletes objects after one day. Version 1 objects sit under that prefix, and the migration deleted their records. No object of this version does.

`setup`, `bind`, `upgrade` and a change of `--retention-days` write the rules. R2 takes up to a day to act on a rule.

`teardown` replaces them with one rule that deletes every object (section 9).

`deployment.retention_high_water_seconds` and its triggers are gone. They kept the one bucket-wide rule above the longest retention any namespace had held, so that R2 never took a live object. Each namespace now has its own rule, and the Worker repairs an entry whose object R2 took.

## 8. Limits

| Resource                         | RFC 0001 and RFC 0003 | This RFC                                |
| -------------------------------- | --------------------- | --------------------------------------- |
| Key                              | 16 KiB                | 1 KiB                                   |
| Fetch request                    | 40 KiB                | 128 KiB                                 |
| Keys read by a fetch             | 1                     | 64                                      |
| Values in a fetch's answer       | N × 4 MiB             | 8 MiB past the first key                |
| Entries in a fetch's answer      | N                     | 128                                     |
| Rows a fetch's statement returns | N                     | 129                                     |
| Blob name                        |                       | 128 characters                          |
| Store without a length           | reserves 72 MiB       | `411`                                   |
| Store that reserves nothing      |                       | up to 64 KiB                            |
| Reads without a token            | unlimited             | 6,000 keys a minute                     |
| Stores at once, per isolate      | 2                     | 40 MiB of buffers, at most 32           |
| Eviction rounds per store        |                       | 10 before, 4 after                      |
| Entries expired per Cron run     |                       | 16 (`paid`: 256)                        |
| Objects deleted per Cron run     | 16 (`paid`: 256)      | 1,000                                   |
| An object's age                  | retention plus 2 days | 90 days, or 1.5 × retention plus 2 days |

- **1 KiB keys** are the shared cache RFC's bound: a cache version, a 32-byte digest and a branch. A longer key is `413`.
- **64 keys** fit one D1 statement, which takes 100 bound parameters. A fetch body of 64 keys of 1 KiB is 66 KiB.
- **6,000 keys a minute** bound the anonymous reads of one address in one namespace (section 3). `setup --anonymous-reads` changes the number or turns the limit off.
- **`LIMITS`** gains `answer`, the bytes of values in a fetch's answer. Like the other limits, it can be lowered and not raised. A lowered `value` or `blob` limit applies to stores: a fetch and a download return what the namespace already holds, whatever its size.
- **Stores are admitted by the bytes they can buffer.** RFC 0001 admitted two stores per isolate, whatever their size, because each allocated its buffers at their limits. A store's buffers now follow its `Content-Length`, so the Worker knows the most a store holds before it reads a byte: 128 KiB for the request, the metadata part and a copy of the value. A blob takes no buffer: its bytes go to R2 as they arrive (section 5). A store at every limit weighs 9.1 MiB, one of 1 MiB weighs 2.1 MiB, and one of 64 KiB weighs 256 KiB.
- **An isolate's stores share 40 MiB,** and at most 32 run at once. Four stores at every limit fit, 18 of 1 MiB, or 32 of 64 KiB. A store alone is always admitted. The deployed suite's maximum payload case sends four stores at every limit at once.
- **A store without room waits in line,** up to 30 seconds as before, and then gets `503 (concurrency_limit)`. It is admitted when there is room for it and for every store that waits ahead of it. Without the line, small stores that arrive later would take each byte that frees up, and a large store would wait out its 30 seconds. A waiting store that stops checking loses its place after 5 seconds.
- **Reads are admitted by count,** 32 per isolate, as before. A read buffers its request body and streams its answer.
- **The request log carries `admission_ms`,** the time a request waited for room. Stores that wait show that the budget binds.
- **Value, metadata, blob and store limits, deadlines and the upload lease** are unchanged.
- **The `FETCH_ENTRY_LIMIT` variable is not added.** An earlier draft capped a fetch at 40 entries on Workers Free, on the reading that a request gets 50 subrequests in all. Workers Free allows [50 subrequests to external services and 1,000 to Cloudflare services](https://developers.cloudflare.com/workers/platform/limits/#subrequests), and R2 reads are the second kind.

## 9. Operator

- **`setup` and `bind`** no longer record a default branch.
- **`setup --anonymous-reads <keys a minute>|off`** sets the read limit of section 3 for the deployment: 1 to 1,000,000, or `off` for a Worker without the binding. Without the flag `setup` writes the template's 6,000, as it writes the `free` profile without `--profile`, so an operator who chose another number repeats the flag. The Deploy to Cloudflare input is `CACHE_ANONYMOUS_READS`.
- **A rate limit's `namespace_id`** is an integer that the account's bindings share: two Workers with the same one share their counts. `setup` derives it from the deployment's name, so two deployments in one account count apart.
- **`policy --pull-requests on|off`** keeps its meaning and its default, off. A pull request's base no longer matters.
- **`policy --retention-days`** now counts from an entry's last use. It writes the namespace's lifecycle rule twice: for the longer of the old and the new retention before the policy changes, and for the new one after it. Under a rule that is too short, R2 would take objects that the retention keeps. A longer retention brings back the entries that the shorter one hid and Cron hasn't removed. From 59 days it also lengthens the time a blob is shared by name, so a blob stored longer ago than the old rule's 90 days can be named again although R2 deleted its object under that rule. The first download of such a blob answers `404` and removes its row, and the next store sends the bytes.
- **`bind`** installs the new namespace's lifecycle rule before it deploys.
- **`purge`** disables the namespace, records the time in `scopes.purged_at` (never an earlier one than it holds) and ends its uploads' leases. It writes one row to `scopes` whatever the namespace holds. Everything stored up to that second is gone for readers, and stays gone when the operator enables the namespace again. Cron then removes rows and objects, `GC_BATCH_SIZE` entries per run: 20,000 entries take about four days on the `free` profile and seven hours on `paid`, and longer while other namespaces have entries to remove. Until then they count against the limits, and a full namespace drops them first.
- **`teardown`** disables the deployment, deletes the Worker, installs one lifecycle rule that deletes every object after a day, deletes the database and tries to delete the bucket. R2 refuses to delete a bucket that holds objects, and removes them within about two days: the operator runs `teardown` again then. It writes no row per entry and waits for no Cron run.
- **`status`** reports counts of entries, blobs, uploads in flight and objects waiting for deletion. It counts the rows themselves, next to the namespaces' counters, so one call reads every row of those four tables.
- **`--entry-limit`** counts entries. RFC 0003 counted keys, each with up to 16 entries, so 20,000 keys bounded 320,000 rows. D1 rows and R2 objects follow entries. The shared cache RFC gives each input state of each task its own key, so a namespace holds many more entries than under RFC 0003. A limit that is too small now costs hits, where it used to refuse stores.

## 10. Rollout

- **Migration `0004_protocol_version_2`** drops the four cache tables, the association columns, `scopes.branch`, the deployment's counters and `retention_high_water_seconds`. It resets every namespace's counters to zero. Namespace registrations, limits, `entries_per_key` and the `pull_requests` switch stay as they are.
- **No data moves.** Every version 2 key carries a new cache version, so no version 2 client would read a version 1 entry.
- **`pnpm operator upgrade`** applies the migration, installs the new lifecycle rules, and deploys the Worker.
- **Between the migration and the deployment,** a few seconds, the old Worker runs on the new schema. Its statements fail and it answers `503`, which clients treat as a miss.
- **Version 1 objects** leave a day or two after the upgrade, through the per-namespace lifecycle rules.
- **Version 1 clients** get the `400` of section 3 from then on. Repositories upgrade Vite+ before or after the server: a version 2 client falls back to version 1 requests against a version 1 server.
- **No rollback past the migration.** A Worker bundle from before it can't run on the new schema.
- **Staging is one database, shared by `main` and every pull request.** A pull request's run that applies a migration changes the schema under `main`'s Worker. The staging workflow therefore deploys a pull request that changes `migrations/` to a Worker, a database and a bucket of its own, runs the deployed suite there with the pull request's token, and removes them. The migration reaches staging when it merges.
- **The migration file changes in place until it merges.** A database that applied an earlier draft of it has to be recreated. Shared staging did, once, before the workflow had that rule.

## 11. Costs and risks

Rows written and read per operation, measured in local workerd against a namespace of 20,000 entries:

| Operation                                              | D1 rows written | D1 rows read       |
| ------------------------------------------------------ | --------------- | ------------------ |
| Store without a blob                                   | 3               | 20                 |
| Store with a new blob                                  | 5               | 23                 |
| Store with new bytes for a name the namespace holds    | 6               | 24                 |
| Store that names a blob without bytes                  | 4               | 22                 |
| Store that names a blob the namespace lacks (`404`)    | 0               | 18                 |
| Store that drops an entry of its key                   | 6               | 28                 |
| Store at the entry limit, which drops one entry        | 6               | 41                 |
| Store at the byte limit, which drops one entry         | 6               | 146                |
| A store of more than 64 KiB, which reserves its length | 2 more          | up to 21 more      |
| A dropped entry whose blob leaves with it              | 2 more          | up to 20 more      |
| Fetch of 1 key that returns 1 entry                    | 0               | 4                  |
| Fetch of 3 keys that returns 10 entries                | 0               | 18                 |
| Fetch of 16 keys that returns 128 entries              | 0               | 162                |
| Fetch of 64 keys that hold 512 entries, 128 returned   | 0               | 164                |
| Fetch of 64 keys that returns 64 entries               | 0               | 194                |
| Fetch of 64 keys that returns nothing                  | 0               | 66                 |
| Recording a use of an entry                            | 2               | 7                  |
| The store that records a deployment near a limit       | 1 more          | 1 more             |
| Cron run with nothing to do                            | 0               | 7                  |
| Cron run that removes 16 expired entries               | 34              | 182                |
| The same, each entry with a blob of its own            | 66, then 16     | 214, then about 65 |
| Purge                                                  | 1               | 1                  |

- **No count grows with what a namespace holds.** `test/quota.test.ts` runs each operation against 5,000 entries and fails when one passes its bound. An earlier draft of this change read the whole namespace on every store and the whole deployment on every Cron run, and a table measured on an empty database didn't show it.
- **A store reads 3 more rows per other registered namespace,** for the deployment's sums.
- **The counts are local workerd's `rows_read` and `rows_written`,** which include index rows. A D1 database on Cloudflare reported the same counts for the statements of an earlier draft: 1 row written for a row of `uploads`, and 3 for an entry with its index row and the counters. The statement that charges a publication and the trigger that uncharges an entry with its blob have run on local workerd only. Nobody has compared a day of traffic with a production bill.
- **D1 Free allows 5 million rows read and 100,000 written a day.** The allowance belongs to [the account](https://developers.cloudflare.com/d1/platform/pricing/), so every D1 database of the account spends it. Past either number, every D1 query fails until midnight UTC, fetches included.
- **Writes bound stores, and an entry is written twice: when it is stored and when it leaves.** A store of at most 64 KiB without a blob writes 3 rows and Cron's expiry of its entry 2, so a namespace in a steady state takes 20,000 such stores a day. A store of more than 64 KiB with a new blob writes 7, and the expiry of the entry with its blob 5: 8,300 a day. In a full namespace every store drops an entry too, and those stores cost 7 and 14 rows: 14,000 and 7,100 a day. Recorded uses spend the same allowance first.
- **Reads bound heavy fetches, and requests bound light ones.** A fetch reads 259 rows at most, with 64 keys that hold 129 entries between them, and 19,300 such fetches read the day's 5 million rows. Fetches of 3 keys read about 18 rows each, and 100,000 of them, the day's requests on Workers Free, read 1.8 million.
- **Reads need no token, so the read allowance is open to anyone.** Keys of a public repository can be computed by running its build. The read limit of section 3 slows one address down and doesn't keep the allowance safe. At 6,000 keys a minute, fetches of 16 keys that hold 8 entries each read about 60,000 rows a minute, so one address needs an hour and a half for the day's 5 million. Keys that hold nothing read about 6,000 rows a minute. A reader with several addresses, or one that reaches several Cloudflare locations, has that much for each. An operator who needs a tighter bound lowers the limit, or adds a rate limiting rule on a custom domain. Each sampled request log and each Cron summary carries `d1_rows_read`, the number to watch.
- **The limit counts addresses, and people share them.** Developers behind one office or VPN address share one count per namespace, and so do the jobs of a self-hosted runner pool behind one NAT whose workflows ask for no token. Their runs past the limit take misses and run their tasks. Cloudflare's documentation advises against limits by address for that reason. Anonymous readers have no other identity to count.
- **Workers Free serves 100,000 requests a day for the whole account, and the read limit doesn't protect them.** Cloudflare counts [every request that reaches a Worker](https://developers.cloudflare.com/workers/platform/pricing/), whatever the Worker answers: the limit runs in the Worker, so a `429` is a request, and so is the `400` to a version 1 client. A namespace's own runs count too, one request for each fetch, blob download and store, along with every other Worker of the account. Past the allowance Cloudflare answers with [error 1027](https://developers.cloudflare.com/workers/platform/limits/) in place of the Worker until midnight UTC, and clients take misses. One address inside the read limit spends the day's requests in 17 minutes with fetches of one key, and a sender that ignores the limit spends them as fast as it sends. Only a rule that Cloudflare applies before the Worker keeps a request out of the count, such as a rate limiting rule on a custom domain. Workers Paid has no daily limit and bills $0.30 per million requests past the 10 million a month it includes.
- **The read limit bounds one address, and matters most on Workers Paid.** On the Free plans a deployment that is read too much stops for the day with or without it: without the limit one address spends D1's reads with 19,300 fetches, and with it the same address spends the account's requests instead. Workers Paid has no daily allowance, so reads become a bill, and the limit bounds that bill for one source. A fetch reads one R2 object for each entry it returns, 128 at most, and 259 rows at most. One address at the limit reads at most 48,000 objects a minute at the default of 8 entries per key, with fetches of 16 keys that hold 8 entries each: 69 million R2 reads a day, about $25 at [$0.36 per million](https://developers.cloudflare.com/r2/pricing/). A namespace that keeps 16 entries per key doubles both. A sender without the limit is bound by its own rate alone. A `workers.dev` deployment can put no Cloudflare rule in front of the Worker, so the limit is the only bound it has.
- **Uses add writes that RFC 0003 didn't have:** two rows each time a use is recorded. A namespace with room records an entry that runs read every day once in 3.5 days: 20,000 such entries take about 11,400 of the 100,000 written rows a day. Near a limit the same entries are recorded daily and take 40,000. The 11,400 follow from the rule and the 2 measured rows. No deployment has run a week of traffic under it.
- **A store of at most 64 KiB makes 2 D1 round trips:** the namespace's policy and the publication. A longer store adds the reservation, and a full namespace adds two or three per eviction round. The size of a blob adds none.
- **A fetch makes one D1 round trip and one R2 read per entry,** up to 128. A Worker has at most [six connections waiting for response headers](https://developers.cloudflare.com/workers/platform/limits/) and queues the rest. A read stops counting once R2 has sent its headers.
- **R2's free allowance is a third bound, and R2 bills past it.** A month includes 10 GB, 1 million Class A operations and 10 million Class B. A store writes one object, or two with blob bytes, at any size: 16,600 stores with blob bytes a day. A fetch reads one object per entry it returns. At 10 reads a lookup, which a lookup of the shared cache RFC reaches with one full index list, the month covers 33,000 lookups a day: about what Workers Free's requests allow at three requests a lookup. Past the allowance R2 has no daily stop: it charges $4.50 per million writes and $0.36 per million reads. An anonymous reader that spends D1's daily reads on fetches of 16 keys with 8 entries each makes about 3.9 million R2 reads a day, about $39 a month on a deployment that pays for nothing else.
- **Workers Free allows 10 ms of CPU per request and per Cron run.** Nobody has measured the CPU time of a fetch of 128 entries, a store or a Cron run on Cloudflare.
- **Any reader keeps records alive,** up to the age limit. Reads need no token, so a client that fetches a namespace's keys once a day stops them from expiring. The namespace's limits still bound its storage, and least recently used entries still go when it is full.
- **The age limit costs a store per live entry per 90 days.** A namespace that keeps 20,000 entries in use stores about 220 of them again each day. Each costs the drop of the old entry, 4 written rows with Cron's delete of its `garbage` row, as much again when its blob aged out with it, and the new store, 3 to 7 rows: 7 to 15 in all, 1,600 to 3,300 of the day's 100,000. Each of those tasks runs once more in the 90 days.
- **An object that no row names stays for up to 90 days, outside the byte limits.** A recreated D1 database leaves every object of the old one. With the default budget of 8 GB held twice, R2 stores 6 GB past its free 10 GB until the old objects leave, about $0.11 a month at $0.0185 per GB. An operator who recreates the database can empty the bucket first.
- **A store of at most 64 KiB is outside the byte limits until it publishes.** R2 can hold 64 KiB more than `byte_limit` for each such store in flight. Only a writer with a valid token adds to it. Reserving for these stores cost two written rows each, and most stores of a `vp run` name a blob the namespace holds or carry a small one.
- **A store of at most 64 KiB can leave objects that no row names.** It deletes its objects when it fails, once its writes to R2 have settled, except when D1's answer to the publication was lost: the entry may exist then. Three more cases leave them: the Worker stops between the R2 write and the delete, the delete fails, or a write never settles, so the delete is never sent. Those objects are at most 64 KiB each, no limit counts them, Cron can't find them, and R2 deletes them at the age limit. A D1 outage leaves one such store's objects for every store that fails in it. The row that let Cron find them cost two written rows per store.
- **A failed store of more than 64 KiB holds its reservation for ten minutes or more,** until Cron removes the upload. In a full namespace that room comes from live entries: a burst of failed stores of large blobs can push out entries that a successful store of the same size would also have pushed out.
- **A refusal can come after an R2 write.** A store whose body ends another way than section 3 requires, or stops while its blob arrives, has written its value. One of more than 64 KiB leaves its upload row and that object for Cron, and a shorter one deletes the object after the answer. A store of at most 64 KiB that names a blob the namespace lacks gets its `404` at the publication: one R2 write, and one delete after the answer.
- **A purged or expired entry holds its place until Cron removes it.** After a purge of a full namespace, the first stores each drop one purged entry.
- **A full namespace loses hits without an error.** RFC 0001 answered `503` when a namespace was full, which an operator sees in logs. Eviction is silent. `status` shows usage against limits.
- **Writers are trusted with every key.** Section 4 and the shared cache RFC's security model say what that means. This server adds no check on a key's branch.
- **Blob names aren't verified.** A store can put any bytes under any name in its namespace. The client's hash check turns a wrong blob into a miss, and the next store replaces it.

## 12. Differences from the shared cache RFC's reference server

The shared cache RFC describes this server in its "Server changes" section. This implementation differs in these places:

- **The fetch budget.** That text stops before a key that would pass the budget "unless that key is the first". This server stops unless the answer is still empty. With the literal rule, a fetch whose first key holds nothing and whose second key holds more than the budget would answer `404` for as long as the second key holds those entries.
- **The sweep.** That text has a daily sweep for entries unused for 7 days. This server's Cron runs every five minutes with a bounded batch, and a fetch hides an expired entry at once.
- **Deleting objects.** That text deletes an entry's value object in the transaction that drops the entry. R2 has no transaction with D1. This server queues the object and deletes it ten minutes later, and Cron's expiry deletes objects before rows.
- **A full deployment.** That text has no deployment-wide limit. This server keeps RFC 0001's, with the rule of section 6.
- **The entry limit.** That text drops entries when a namespace passes its "key or byte limit". This server counts entries.
- **A store refused for volume.** That text refuses no store for volume. This server bounds the D1 queries of one store, so a store that reserves gets `503 (capacity)` after it dropped 25,936 entries and still doesn't fit (section 6).
- **Recency within a day.** That text calls entries used on the same day equally recent for eviction. This server orders them by recorded time, so a store ranks as the newest use (section 6).
- **Recording a use.** That text records a use at most once a day. This server records one when the recorded time is half a retention old, and when it is a day old, or a seventh of a shorter retention, in a namespace near a limit. An entry therefore exists for a retention and a half after its recorded use: the retention after its last use at least, as that text asks, and up to 10.5 days without a use at the default 7.
- **`401`.** That text answers `403` to every refused writer. This server answers `401` to a missing, malformed or expired token and `403` to a token the policy refuses, as RFC 0001 did.
- **Public repositories only.** This server refuses a token whose repository is private or internal. That text has no such rule.
- **Pushes to a merge queue's branch.** That text takes stores from pushes to any branch and refuses merge queue runs. This server also refuses a `push` to a `gh-readonly-queue/` branch, which is a merge queue run under another event (section 4).
- **Small stores.** That text says a store reserves about 10 MiB whatever its size and that an isolate admits two at a time. Here a store's buffers follow its length, and an isolate admits stores by those bytes (section 8).
- **A limit on reads.** That text serves every read. This server answers `429` to an address past its limit on reads without a token, and takes a token on `fetch` and `blob` to leave a run outside the limit. A client that sends its token on stores only reads as an anonymous one.
- **Refusals.** A fetch body over 128 KiB is `413`, where that text lets a server stop reading keys. A multipart part with another name, a repeated CBOR field and a store without `Content-Length` (`411`) are refused. So are a blob part before the metadata and a body that doesn't end right after the blob with the closing delimiter and one CRLF: that text states no order of the parts and no ending. Unknown CBOR fields are ignored, as required.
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
- **Keeping the deployment's counters.** Every store would write the deployment row, which serializes stores of all namespaces on one row. Summing at most 100 namespace rows on every store costs 3 rows read per namespace and no writes.
- **Evicting across namespaces by recency.** It needs an index on `used_at` alone, which every use and every store would update.
- **Counting keys in `entry_limit`.** RFC 0003 did. The count needs a lookup per inserted and deleted row, one eviction statement can't know how many rows free a key, and the limit bounds neither D1 rows nor R2 objects.
- **Marking a purged namespace's entries as unused.** An earlier draft set `used_at` to 0 on every entry: one index row and one table row written per entry before Cron deleted anything, 40,000 rows for a default namespace on a 100,000 a day allowance.
- **Draining a deployment before `teardown` deletes it.** The same draft waited for Cron to remove every entry, at 16 a run. The database is deleted whole, and a lifecycle rule empties the bucket without a row written.
- **Queueing every value object in `garbage`.** Cron's expiry then writes 4 rows per entry: the entry, the counters, and a `garbage` row in and out. Entries that expired ten minutes ago need no second wait.
- **A `published` state on the upload.** An earlier draft marked the upload first and made every later statement of the publication depend on the mark: one written row per store. The inserted entry carries the same fact.
- **Charging a reservation to the namespace's counter.** An earlier draft did, through triggers on `uploads`: two written rows per store that reserves, one to add the charge and one to take it back. The stores in flight are few, and a store that checks a limit reads their rows.
- **A trigger on `blobs` that uncharges a deleted blob.** The same draft had one, so an entry that left with its blob wrote the counters' row twice: once for the entry and once for the blob. The trigger on `entries` uncharges both. The one statement that deletes a blob's row without an entry, for an object that R2 deleted, uncharges it by hand.
- **A trigger that charges each inserted row.** The same draft charged an entry through one trigger and its blob through another, so a store with blob bytes wrote the counters' row twice. One statement of the publication charges both. A statement that inserts a row by hand now has to charge it too, which the tests and the deployed suite's fixtures do.
- **An `uploads` row for every store.** A later draft gave a store of at most 64 KiB a row that reserved nothing, so that Cron found a failed store's objects: two written rows and one D1 round trip per store, 5 written rows where a store now writes 3. A failed store deletes its own objects instead, and the age limit removes what it couldn't.
- **Reserving for no store.** A burst of 64 MiB blobs in flight could then take R2 far past a namespace's limit before any of them published.
- **`413` for a store that `capacity` refuses.** `vp run` gives a store up on its first `413`, and tries one again after a `503` (section 6). `413` already answers a store larger than a byte limit, which no later try fits, and both cases of `capacity` clear by themselves: a store that fits a second later would be lost. The three extra tries of a `503` cost up to 3 requests and 3 times the rows of section 6, none of them written. `503` has a cost of its own: when three stores in a row fail all four tries, `vp run` skips its stores for 30 seconds, those of at most 64 KiB included, which the Worker takes whatever is in flight.
- **`429` for the same store.** `vp run` waits up to 10 seconds of a `429`'s `Retry-After`, and every store of the run waits with it.
- **Keeping a namespace's policy in the isolate for a store.** Every store reads the policy before it checks its token: 2 rows and one D1 round trip, measured in local workerd, of the 20 rows and 2 round trips of a store of at most 64 KiB without a blob. An isolate that kept the row for 60 seconds would save them, and a refused store would read nothing. Written rows bound stores, so a namespace in a steady state saves 40,000 read rows a day at most, under 1% of the 5 million that D1 Free allows, and nobody has measured the round trip's time on Cloudflare. A stale copy publishes nothing, since the reservation and the publication check the policy version and the switches themselves. It fails stores instead. `setup`, `bind` and `purge` each raise the version, so for up to 60 seconds after any of them, a raised limit included, a store that reaches an isolate with the old copy gets `503`: one of more than 64 KiB at its reservation, a shorter one after it wrote its objects. A pull request's store stays `403` for as long after the namespace turned pull requests on. Reading the row again on a mismatch or a refusal would hide the stale copy, at the cost of a second path through the reservation and the publication.
- **A token on every read.** It would bound reads by GitHub's own issuance. Pull requests from forks get no token and developers' machines have none, and the shared cache RFC has both read.
- **Reading every row of a fetch's keys.** An earlier draft's statement had no limit, and the Worker cut the answer: 642 rows read for 64 keys of 8 entries, to answer 128.
- **Sorting in SQLite, to cut on a key's newest rows.** `ORDER BY` reads every row of the keys before the limit applies, and a row more per entry: 1,154 rows for the same fetch.
- **A value of at most 4 KiB in its entry's D1 row.** An earlier draft stored such a value in `entries` and wrote no R2 object for it. Index entries of the shared cache RFC, about 2 KiB at most, would fit, and result values wouldn't: eight of them from the local caches of three projects measured 3 to 41 KB, 14 KB at the median. It was taken out again.
  - **What it saved.** A lookup of the shared cache RFC reads one full index list, then one result and its blob: 2 R2 reads where this server makes 10. A store that drops such an entry wrote 5 rows where it writes 6 and Cron a seventh. Every other store and every fetch read and wrote the same rows.
  - **D1 hands a statement's whole result to the Worker, and R2 streams an object.** A fetch held up to 1 MiB of its statement's values as hex text, and the 512 KiB of its answer until the client had read them. A client that reads slowly, or doesn't read, keeps that memory after the fetch gave its slot back, and reads need no token. Bounding it takes a memory budget for unread answers and a deadline for writing them. With values in R2 a fetch holds no value.
  - **The database grows by the values.** An entry took up to 4.7 KiB: 95 MB for 20,000 entries, of the 500 MB that D1 Free gives a database.
  - **A fetch decodes the values.** D1 answers a BLOB as an array of numbers, so the statement returned hex text. For 512 values of 4 KiB, Node 26 took 1.3 ms to parse the text and 1.2 ms to decode it, of the 10 ms of CPU that Workers Free allows a request.
  - **A value has two paths** in the store, the fetch, cleanup and the limits.
- **Limiting every read by address.** CI sends a cold run's lookups in one burst, and jobs of one repository can share a runner address, so a limit low enough to slow a reader down would cost CI its hits. With the token exemption the limit can sit below what CI sends.
- **Counting requests.** A fetch of 64 keys reads up to 259 rows and a fetch of one key reads 4. A limit in requests would have to assume the first for every fetch.
- **A rate limiting rule in front of the Worker.** WAF rules apply to a zone, so a `workers.dev` deployment has none, and a rule can't weigh a fetch by its keys or verify a token. An operator with a custom domain can still add one.
- **A Durable Object that counts.** It is the way to one strict count across Cloudflare's locations. Every anonymous read would pay a second request and a storage write for it.
- **A multipart upload for a blob over 5 MiB.** RFC 0001 buffered a blob in 5 MiB parts, since R2 takes a stream only with its length. Measured in local workerd, a store with a new blob made 2 R2 writes up to 5 MiB, then 5 at 10 MiB, 7 at 20, 11 at 40 and 16 at 64, each a Class A operation, plus one more written D1 row and one more D1 round trip to record the upload's ID. One `put` makes 2 at every size.
  - **Memory:** a store over 5 MiB held two parts, 10 MiB, so a store at every limit weighed 19.1 MiB and an isolate admitted two. Without parts it weighs 9.1 MiB and an isolate admits four.
  - **Cleanup:** Cron aborted the multipart upload of a failed store, and kept the upload when the abort failed. R2 stores nothing of a `put` that ends early, so that step is gone.
  - **What the `put` needs:** the body rules of section 3, which give the blob's length before its first byte.
- **The blob's length in the metadata.** A `blob_size` field would free the body's ending and the order check. It is a change to the protocol, which the shared cache RFC owns.
- **Admitting more stores by count.** A count can't tell a store of 5 KiB from one of 72 MiB. Fourteen stores at every limit would hold an isolate's 128 MiB.
- **Leases that follow each buffer as it grows.** A deployment's own copy counts every buffer when it allocates it ([issue 48](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/issues/48)). This server refuses a store without `Content-Length`, so one number at admission bounds the same buffers, and the code that reads the body keeps no count.
- **A budget of three stores at every limit.** Nobody has run three such stores in one isolate on Cloudflare. The 40 MiB keep the largest case at the two that the release exercise runs.
- **A budget share for pull requests.** The shared cache RFC rejects it: least recently used entries go first, and the default branch's runs keep reading theirs.
- **Content-addressed blobs that the server verifies.** The Worker would hash up to 64 MiB per store within its CPU allowance. The client checks each download instead.

## 14. Open questions

- **The default `entry_limit`.** It is 20,000 entries per namespace and per deployment. The shared cache RFC expects operators to raise it, and nobody has measured how many entries a repository holds under the new client.
- **The 64 KiB below which a store reserves nothing.** `LIMITS.unreserved` can lower it. The eight result values measured in section 13 are 41 KB at most, so a store of one of them that sends no blob bytes stays under it. Nobody has measured the requests of a CI run, blobs included.
- **The 6,000 keys a minute for anonymous reads.** Nobody has measured what a developer's cold run or a fork's pull request reads under the new client. The number is a guess from the shared cache RFC's lookup shape.
- **Reads of a workflow that asks for no token.** A job without `id-token: write` reads as an anonymous one, and so does every job until `vp run` sends its token on fetches.
- **Whether to keep the per-namespace rules for version 1 objects** after those objects are gone. They delete nothing from then on.
- **The 90 days.** A shorter limit removes stray objects sooner and stores records in constant use more often. Nobody has measured how many entries of a repository live past 30 or 90 days, so the rows that the longer limit saves are an upper bound.
- **The 16 entries a Cron run expires on `free`.** With the default limits the batch keeps up (section 7). A deployment with a retention under 2.9 days, or an entry limit over 48,384, can have more to expire than 16 a run removes, and the operator has no setting for the batch: the profile fixes it. Nobody has measured a Cron run's CPU time against the 10 ms that Workers Free allows it.
- **A namespace that takes pushes from protected branches only.** GitHub's discovery document lists a `ref_protected` claim. A namespace switch could admit only `push` tokens that carry it as `true`, with no branch list. Nobody has checked the claim on a real token yet, and the shared cache RFC wants pushes to any branch to store, so the mode would be opt-in.
- **The 40 MiB of store buffers per isolate.** Nobody has measured an isolate's memory on Cloudflare with the budget full, and Cloudflare's documentation doesn't say what the R2 binding holds of a streamed `put`. The deployment of issue 48 ran 277 stores without a refusal under a budget of 96 MiB and its own accounting, with stores of about 1.4 MiB.
