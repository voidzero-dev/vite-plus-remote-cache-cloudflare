-- Protocol version 2 (RFC 0004): several keys per fetch, blobs under the names that stores give
-- them, and records that leave by disuse. Cache data is disposable, so the cache tables are
-- recreated empty. Namespace registrations, policy and limits stay.
DROP TABLE entries;
DROP TABLE associations;
DROP TABLE generations;
DROP TABLE maintenance;
DROP TRIGGER changed_policy;
DROP TRIGGER initial_retention;
DROP TRIGGER increased_retention;
ALTER TABLE scopes DROP COLUMN association_limit;
ALTER TABLE scopes DROP COLUMN association_count;
-- The write policy admits a push to any branch, so no branch is registered.
ALTER TABLE scopes DROP COLUMN branch;
ALTER TABLE deployment DROP COLUMN association_limit;
ALTER TABLE deployment DROP COLUMN association_count;
-- The deployment's usage is the sum of its namespaces' usage. Each publication reads it, and each
-- reservation that must fit.
ALTER TABLE deployment DROP COLUMN charged_bytes;
ALTER TABLE deployment DROP COLUMN entry_count;
-- Each namespace has a lifecycle rule of its own, and the operator computes the age of the bucket's
-- rule from the namespaces' retentions. The Worker repairs an entry whose object a rule took. No
-- column holds the longest retention any more.
ALTER TABLE deployment DROP COLUMN retention_high_water_seconds;
UPDATE scopes SET charged_bytes = 0, entry_count = 0;
-- A purge sets `purged_at`. What the namespace stored up to that second is gone, whether or not
-- cleanup removed its rows: an entry last used by then, and a blob stored by then.
ALTER TABLE scopes ADD COLUMN purged_at INTEGER NOT NULL DEFAULT 0;
-- The last time a store found the deployment within a fifth of one of its limits, to the hour.
-- While the time is recent, a fetch records a use that is a day old, or a seventh of a retention
-- under a week. A namespace needs no such column: a fetch reads its row and sees how full it is.
ALTER TABLE deployment ADD COLUMN near_limit_at INTEGER NOT NULL DEFAULT 0;

-- Direct policy edits must invalidate uploads that captured the previous policy.
CREATE TRIGGER changed_policy AFTER UPDATE OF endpoint, repository_id, repository_owner_id,
  enabled, writes_enabled, pull_requests, retention_seconds, byte_limit, entry_limit ON scopes
WHEN NEW.policy_version = OLD.policy_version
BEGIN
  UPDATE scopes SET policy_version = OLD.policy_version + 1 WHERE scope_id = NEW.scope_id;
END;

-- A write in flight that reserves room: a store of a value, or an upload of a blob. The row
-- exists before the write puts an object, so cleanup can find every object a failed write left.
-- `charged_bytes` reserves the request's length. By default a store reserves nothing and has no
-- row here: the first row it writes is its entry.
-- - `seq` numbers the rows in the order in which they reserved: one more than the highest number in
--   the table. Of a blob's uploads whose bytes R2 holds, the store that names it takes the one that
--   reserved last.
-- - A store's publication adds the entry and deletes the row in one transaction.
-- - `object` is the one R2 object the write puts: a store's value, or an upload's blob.
-- - The row of an upload of a blob holds the blob's name, `blob`, and its length is the bytes it
--   reserves. Once R2 holds the object, the bytes wait for a store to name them, until `lease_until`.
--   No statement marks that moment: the store asks R2 for the object. Its publication gives the
--   name the upload's object and deletes the row, in its transaction. A blob that no store names
--   leaves with its row, like the objects of a failed store.
CREATE TABLE uploads (
  upload_id TEXT PRIMARY KEY,
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  seq INTEGER NOT NULL,
  policy_version INTEGER NOT NULL,
  lease_until INTEGER NOT NULL,
  object TEXT NOT NULL,
  charged_bytes INTEGER NOT NULL CHECK (charged_bytes >= 0),
  blob TEXT
) WITHOUT ROWID;
-- A blob under the name its store gave it. `object` is the R2 object that holds its bytes: a store
-- with bytes for a name that exists writes a new object and moves the name to it. `stored_at` is
-- the time of the store that sent the bytes.
CREATE TABLE blobs (
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  name TEXT NOT NULL,
  object TEXT NOT NULL,
  size INTEGER NOT NULL CHECK (size >= 0),
  stored_at INTEGER NOT NULL,
  PRIMARY KEY (scope_id, name)
) WITHOUT ROWID;
-- One row per entry. `seq` numbers the stores of a key in order, so the newest sort first even
-- within one second. `used_at` is the time of the store, then of a fetch that returned the entry: a
-- fetch records its use when the recorded time is half a retention old. Near a limit it does when
-- that time is a day old, or a seventh of a retention under a week. `blob` is the name of the
-- entry's blob, if it has one. No foreign key ties it to `blobs`: deleting a blob would then search
-- the namespace's entries for rows that name it, by a plan that reads all of them. The
-- publication's guard and the `release_entry` trigger keep every entry's blob in place inside their
-- transactions.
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
-- R2 objects that nothing names any more. Cron deletes an object once `delete_after` has passed:
-- a fetch or a download that selected the object just before it was dropped can still read it.
CREATE TABLE garbage (
  delete_after INTEGER NOT NULL,
  object TEXT NOT NULL,
  PRIMARY KEY (delete_after, object)
) WITHOUT ROWID;
-- Cleanup deletes the value objects of entries that have been gone for the grace period, then
-- their rows. `objects_deleted` is 1 while it deletes those rows, inside its transaction, and tells
-- `release_entry` that no object is left to queue.
CREATE TABLE cleanup (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  objects_deleted INTEGER NOT NULL DEFAULT 0 CHECK (objects_deleted IN (0, 1))
);
INSERT INTO cleanup (id) VALUES (1);

-- `charged_bytes` of a namespace covers its entries' values and its blobs, and `entry_count`
-- counts its entries, which is what its rows in D1 and its value objects follow.
-- - The publication that adds an entry charges it and the bytes of its blob in one statement of
--   its own, one written row. No trigger charges an inserted row.
-- - `release_entry` uncharges an entry that leaves, whatever statement removes it, and the blob
--   that leaves with it, in one written row.
-- - A statement that deletes a blob's row itself uncharges the blob. The Worker has one, for a
--   blob whose object R2 deleted.
-- - An upload in flight is charged to no counter. A reservation adds what the rows of `uploads` hold
--   to these counters when it checks a limit, and a publication leaves them out.
-- New bytes for a name: the publication charged the difference in size, and the old object goes
-- after the grace period.
CREATE TRIGGER replace_blob AFTER UPDATE OF object ON blobs WHEN NEW.object != OLD.object BEGIN
  INSERT OR IGNORE INTO garbage (delete_after, object) VALUES (unixepoch() + 600, OLD.object);
END;
-- A blob's object goes after the grace period, whatever statement deletes its row. This trigger
-- leaves the counters alone: a second trigger that wrote them would cost each entry that leaves
-- with its blob a written row.
CREATE TRIGGER release_blob AFTER DELETE ON blobs BEGIN
  INSERT OR IGNORE INTO garbage (delete_after, object) VALUES (unixepoch() + 600, OLD.object);
END;
-- Every way an entry leaves runs this: a store past the key's limit, a full namespace, expiry and
-- a purge. Its value object goes after the grace period, unless cleanup deleted it already. Its
-- blob goes with the last entry that names it, in the same transaction, so a blob that is leaving
-- gains no entry. The first statement uncharges the entry and, when the last statement is about
-- to delete the blob, the blob's bytes.
CREATE TRIGGER release_entry AFTER DELETE ON entries BEGIN
  UPDATE scopes SET entry_count = entry_count - 1,
    charged_bytes = charged_bytes - OLD.value_size - coalesce((
      SELECT b.size FROM blobs b WHERE b.scope_id = OLD.scope_id AND b.name = OLD.blob
        AND NOT EXISTS (SELECT 1 FROM entries WHERE scope_id = OLD.scope_id AND blob = OLD.blob)
    ), 0)
    WHERE scope_id = OLD.scope_id;
  INSERT OR IGNORE INTO garbage (delete_after, object)
    SELECT unixepoch() + 600, OLD.value_object
    WHERE coalesce((SELECT objects_deleted FROM cleanup), 0) = 0;
  DELETE FROM blobs WHERE scope_id = OLD.scope_id AND name = OLD.blob
    AND NOT EXISTS (SELECT 1 FROM entries WHERE scope_id = OLD.scope_id AND blob = OLD.blob);
END;
