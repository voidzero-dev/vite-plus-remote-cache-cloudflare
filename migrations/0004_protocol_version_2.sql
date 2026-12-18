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
-- The deployment's usage is the sum of its namespaces' usage, read when a store needs room.
ALTER TABLE deployment DROP COLUMN charged_bytes;
ALTER TABLE deployment DROP COLUMN entry_count;
-- Objects no longer leave by age, so no lifecycle rule follows the longest retention.
ALTER TABLE deployment DROP COLUMN retention_high_water_seconds;
UPDATE scopes SET charged_bytes = 0, entry_count = 0;

-- Direct policy edits must invalidate uploads that captured the previous policy.
CREATE TRIGGER changed_policy AFTER UPDATE OF endpoint, repository_id, repository_owner_id,
  enabled, writes_enabled, pull_requests, retention_seconds, byte_limit, entry_limit ON scopes
WHEN NEW.policy_version = OLD.policy_version
BEGIN
  UPDATE scopes SET policy_version = OLD.policy_version + 1 WHERE scope_id = NEW.scope_id;
END;

-- A store in flight. The row exists before the store writes an object, so cleanup can find every
-- object a failed store left. `charged_bytes` reserves the request's length until publication.
-- Publication marks the row `published`, adds the entry and deletes the row in one transaction.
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
-- A blob under the name its store gave it. `object` is the R2 object that holds its bytes: a store
-- with bytes for a name that exists writes a new object and moves the name to it.
CREATE TABLE blobs (
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  name TEXT NOT NULL,
  object TEXT NOT NULL,
  size INTEGER NOT NULL CHECK (size >= 0),
  PRIMARY KEY (scope_id, name)
) WITHOUT ROWID;
-- One row per entry. `seq` numbers the stores of a key in order, so the newest sort first even
-- within one second. `used_at` is the time of the store, then of the last fetch that returned the
-- entry, recorded at most once a day. `blob` is the name of the entry's blob, if it has one.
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
-- R2 objects that nothing names any more. Cron deletes an object once `delete_after` has passed:
-- a fetch or a download that selected the object just before it was dropped can still read it.
CREATE TABLE garbage (
  delete_after INTEGER NOT NULL,
  object TEXT NOT NULL,
  PRIMARY KEY (delete_after, object)
) WITHOUT ROWID;

-- `charged_bytes` of a namespace covers its uploads in flight, its entries' values and its blobs.
-- `entry_count` counts its keys: a key's first entry counts it, and its last entry's removal
-- uncounts it.
CREATE TRIGGER charge_upload AFTER INSERT ON uploads BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes + NEW.charged_bytes WHERE scope_id = NEW.scope_id;
END;
CREATE TRIGGER release_upload AFTER DELETE ON uploads BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes - OLD.charged_bytes WHERE scope_id = OLD.scope_id;
END;
CREATE TRIGGER charge_blob AFTER INSERT ON blobs BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes + NEW.size WHERE scope_id = NEW.scope_id;
END;
-- New bytes for a name: the old object goes after the grace period.
CREATE TRIGGER replace_blob AFTER UPDATE OF object ON blobs WHEN NEW.object != OLD.object BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes + NEW.size - OLD.size WHERE scope_id = NEW.scope_id;
  INSERT OR IGNORE INTO garbage (delete_after, object) VALUES (unixepoch() + 600, OLD.object);
END;
CREATE TRIGGER release_blob AFTER DELETE ON blobs BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes - OLD.size WHERE scope_id = OLD.scope_id;
  INSERT OR IGNORE INTO garbage (delete_after, object) VALUES (unixepoch() + 600, OLD.object);
END;
CREATE TRIGGER charge_entry BEFORE INSERT ON entries BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes + NEW.value_size,
    entry_count = entry_count + (NOT EXISTS (SELECT 1 FROM entries WHERE scope_id = NEW.scope_id AND key = NEW.key))
    WHERE scope_id = NEW.scope_id;
END;
-- Every way an entry leaves runs this: a store past the key's limit, a full namespace, expiry and
-- a purge. Its value object goes after the grace period, and its blob goes with the last entry that
-- names it, in the same transaction, so a blob that is leaving gains no entry.
CREATE TRIGGER release_entry AFTER DELETE ON entries BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes - OLD.value_size,
    entry_count = entry_count - (NOT EXISTS (SELECT 1 FROM entries WHERE scope_id = OLD.scope_id AND key = OLD.key))
    WHERE scope_id = OLD.scope_id;
  INSERT OR IGNORE INTO garbage (delete_after, object) VALUES (unixepoch() + 600, OLD.value_object);
  DELETE FROM blobs WHERE scope_id = OLD.scope_id AND name = OLD.blob
    AND NOT EXISTS (SELECT 1 FROM entries WHERE scope_id = OLD.scope_id AND blob = OLD.blob);
END;
