-- Protocol version 2: partitions, shared blobs, several protected branches, and no associations.
-- Cache data is disposable, so the cache tables are recreated empty. Namespace registrations, policy
-- and limits stay. The R2 bucket's lifecycle rules delete the old objects. Entries stored before
-- this migration carry no record of their writer, so none of them can be filed under a partition.
DROP TABLE entries;
DROP TABLE associations;
DROP TABLE generations;
DROP TABLE maintenance;
DROP TRIGGER changed_policy;
ALTER TABLE scopes DROP COLUMN association_limit;
ALTER TABLE scopes DROP COLUMN association_count;
ALTER TABLE deployment DROP COLUMN association_limit;
ALTER TABLE deployment DROP COLUMN association_count;
UPDATE scopes SET charged_bytes = 0, entry_count = 0;
UPDATE deployment SET charged_bytes = 0, entry_count = 0;
-- Branches whose pushes store protected entries, besides the default branch in `branch`:
-- a JSON array of full refs, such as ["refs/heads/release/1.x"].
ALTER TABLE scopes ADD COLUMN protected_branches TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(protected_branches));
-- Pull request uploads are on from this version, in every namespace: a pull request's entries live
-- in the partition of its head branch, which no protected-branch build reads. An operator can turn
-- them off.
ALTER TABLE scopes DROP COLUMN pull_requests;
ALTER TABLE scopes ADD COLUMN pull_requests INTEGER NOT NULL DEFAULT 1 CHECK (pull_requests IN (0, 1));

-- Direct policy edits must invalidate uploads that captured the previous policy.
CREATE TRIGGER changed_policy AFTER UPDATE OF endpoint, repository_id, repository_owner_id, branch,
  protected_branches, enabled, writes_enabled, pull_requests, retention_seconds, byte_limit, entry_limit ON scopes
WHEN NEW.policy_version = OLD.policy_version
BEGIN
  UPDATE scopes SET policy_version = OLD.policy_version + 1 WHERE scope_id = NEW.scope_id;
END;

-- `partition` is the one the writer's token earns: protected, shared:<branch> or queue:<commit>.
-- An entry stored with the ID of a blob the namespace holds can name that blob's object in
-- `blob_object`, so several generations can share one object. `blob_uploaded_at` is when the upload
-- of that object began. `charged_bytes` of a published generation covers its value, and its blob
-- too if it pays for the object: each object is charged to one of the generations that name it.
CREATE TABLE generations (
  generation_id TEXT PRIMARY KEY,
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  partition TEXT NOT NULL CHECK (partition = 'protected'
    OR (substr(partition, 1, 7) = 'shared:' AND length(partition) > 7)
    OR (substr(partition, 1, 6) = 'queue:' AND length(partition) > 6)),
  state TEXT NOT NULL CHECK (state IN ('uploading', 'ready', 'retired', 'deleting')),
  policy_version INTEGER NOT NULL,
  token_exp INTEGER NOT NULL,
  created_at INTEGER NOT NULL DEFAULT (unixepoch()),
  lease_until INTEGER NOT NULL,
  gc_after INTEGER NOT NULL,
  gc_claim TEXT,
  key BLOB,
  value_object TEXT NOT NULL UNIQUE,
  blob_object TEXT NOT NULL,
  blob_id TEXT,
  blob_uploaded_at INTEGER,
  upload_id TEXT,
  value_size INTEGER NOT NULL DEFAULT 0 CHECK (value_size >= 0),
  blob_size INTEGER NOT NULL DEFAULT 0 CHECK (blob_size >= 0),
  charged_bytes INTEGER NOT NULL CHECK (charged_bytes >= 0),
  expires_at INTEGER,
  retired_at INTEGER,
  UNIQUE (scope_id, generation_id)
);
CREATE INDEX generations_blob ON generations(scope_id, blob_id) WHERE blob_id IS NOT NULL;
CREATE INDEX generations_blob_object ON generations(blob_object);
CREATE INDEX generations_gc ON generations(gc_after);
-- One row per live entry. A key keeps up to `entries_per_key` of them in each partition. `seq`
-- numbers the publications of a key in a partition, so the newest sort first even within one second.
CREATE TABLE entries (
  scope_id TEXT NOT NULL REFERENCES scopes(scope_id),
  key BLOB NOT NULL CHECK (typeof(key) = 'blob'),
  partition TEXT NOT NULL,
  generation_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  PRIMARY KEY (scope_id, key, partition, generation_id),
  FOREIGN KEY (scope_id, generation_id) REFERENCES generations(scope_id, generation_id) ON DELETE CASCADE
) WITHOUT ROWID;
CREATE INDEX entries_generation ON entries(generation_id);
CREATE UNIQUE INDEX entries_seq ON entries(scope_id, key, partition, seq);

-- Parenthesize CASE expressions so the D1 REST parser preserves each trigger body.
CREATE TRIGGER reserve_capacity BEFORE INSERT ON generations BEGIN
  SELECT (CASE WHEN NOT EXISTS (
    SELECT 1 FROM scopes s, deployment d WHERE s.scope_id = NEW.scope_id
      AND s.enabled = 1 AND s.writes_enabled = 1 AND d.enabled = 1 AND d.writes_enabled = 1
      AND s.policy_version = NEW.policy_version AND NEW.token_exp > unixepoch()
      AND s.charged_bytes + NEW.charged_bytes <= s.byte_limit
      AND d.charged_bytes + NEW.charged_bytes <= d.byte_limit
  ) THEN RAISE(ABORT, 'cache_admission_denied') END);
END;
CREATE TRIGGER charge_generation AFTER INSERT ON generations BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes + NEW.charged_bytes WHERE scope_id = NEW.scope_id;
  UPDATE deployment SET charged_bytes = charged_bytes + NEW.charged_bytes;
END;
CREATE TRIGGER adjust_generation AFTER UPDATE OF charged_bytes ON generations BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes + NEW.charged_bytes - OLD.charged_bytes WHERE scope_id = NEW.scope_id;
  UPDATE deployment SET charged_bytes = charged_bytes + NEW.charged_bytes - OLD.charged_bytes;
END;
CREATE TRIGGER release_generation AFTER DELETE ON generations BEGIN
  UPDATE scopes SET charged_bytes = charged_bytes - OLD.charged_bytes WHERE scope_id = OLD.scope_id;
  UPDATE deployment SET charged_bytes = charged_bytes - OLD.charged_bytes;
END;

-- `entry_limit` counts the keys of each partition: a key's first entry in a partition counts it,
-- and deleting its last entry there uncounts it.
CREATE TRIGGER count_entry BEFORE INSERT ON entries
WHEN NOT EXISTS (SELECT 1 FROM entries WHERE scope_id = NEW.scope_id AND key = NEW.key AND partition = NEW.partition)
BEGIN
  SELECT (CASE WHEN EXISTS (
    SELECT 1 FROM scopes s, deployment d WHERE s.scope_id = NEW.scope_id
      AND (s.entry_count >= s.entry_limit OR d.entry_count >= d.entry_limit)
  ) THEN RAISE(ABORT, 'cache_entry_limit') END);
  UPDATE scopes SET entry_count = entry_count + 1 WHERE scope_id = NEW.scope_id;
  UPDATE deployment SET entry_count = entry_count + 1;
END;
CREATE TRIGGER uncount_entry AFTER DELETE ON entries
WHEN NOT EXISTS (SELECT 1 FROM entries WHERE scope_id = OLD.scope_id AND key = OLD.key AND partition = OLD.partition)
BEGIN
  UPDATE scopes SET entry_count = entry_count - 1 WHERE scope_id = OLD.scope_id;
  UPDATE deployment SET entry_count = entry_count - 1;
END;

-- All publication mutations inherit the guarded state change's transaction.
-- A zero-row guard fires no trigger. A quota failure rolls every mutation back.
-- Publication adds an entry to the key in the generation's partition, then retires that partition's
-- live entries of the key past its newest `entries_per_key`. Only live entries are ranked: after a
-- retention cut a newer entry can expire before an older one, and an expired row Cron hasn't removed
-- yet must not push a live entry out.
CREATE TRIGGER publish_generation AFTER UPDATE OF state ON generations
WHEN OLD.state = 'uploading' AND NEW.state = 'ready'
BEGIN
  INSERT INTO entries (scope_id, key, partition, generation_id, seq)
    VALUES (NEW.scope_id, NEW.key, NEW.partition, NEW.generation_id,
      (SELECT coalesce(max(seq), 0) + 1 FROM entries
        WHERE scope_id = NEW.scope_id AND key = NEW.key AND partition = NEW.partition));
  UPDATE generations SET state = 'retired', retired_at = unixepoch(),
    gc_after = (CASE WHEN expires_at > unixepoch() THEN unixepoch() + 600 ELSE unixepoch() END)
    WHERE generation_id IN (
      SELECT g.generation_id FROM entries e JOIN generations g ON g.generation_id = e.generation_id
      WHERE e.scope_id = NEW.scope_id AND e.key = NEW.key AND e.partition = NEW.partition
        AND g.state = 'ready' AND g.expires_at > unixepoch()
      ORDER BY e.seq DESC
      LIMIT -1 OFFSET (SELECT entries_per_key FROM scopes WHERE scope_id = NEW.scope_id));
  DELETE FROM entries WHERE scope_id = NEW.scope_id AND key = NEW.key AND partition = NEW.partition
    AND generation_id IN (
      SELECT g.generation_id FROM entries e JOIN generations g ON g.generation_id = e.generation_id
      WHERE e.scope_id = NEW.scope_id AND e.key = NEW.key AND e.partition = NEW.partition AND g.state = 'retired');
END;
