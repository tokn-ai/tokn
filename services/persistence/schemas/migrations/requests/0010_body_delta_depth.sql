-- Retain the previous tables during the copy so the schema change works with
-- foreign-key enforcement enabled. Qualify writes for attached day databases.
ALTER TABLE main.request_bodies RENAME TO request_bodies_v9;
ALTER TABLE main.body_objects RENAME TO body_objects_v9;

CREATE TABLE main.body_objects (
  hash BINARY(32) PRIMARY KEY CHECK (typeof(hash) = 'blob' AND length(hash) = 32),
  base BINARY(32) REFERENCES body_objects(hash),
  depth INTEGER NOT NULL CHECK (typeof(depth) = 'integer'),
  size INTEGER NOT NULL CHECK (typeof(size) = 'integer' AND size >= 0),
  payload BLOB NOT NULL CHECK (typeof(payload) = 'blob'),
  CHECK (
    (base IS NULL AND depth = 0 AND length(payload) = size) OR
    (typeof(base) = 'blob' AND length(base) = 32 AND base <> hash AND depth BETWEEN 1 AND 128)
  )
) WITHOUT ROWID;
CREATE TABLE main.request_bodies (
  request_id TEXT NOT NULL REFERENCES request_connection(request_id),
  slot INTEGER NOT NULL CHECK (slot IN (0, 1, 2, 3)),
  body_hash BINARY(32) NOT NULL REFERENCES body_objects(hash)
    CHECK (typeof(body_hash) = 'blob' AND length(body_hash) = 32),
  flags INTEGER NOT NULL CHECK (flags IN (0, 1, 2, 3)),
  PRIMARY KEY (request_id, slot)
) WITHOUT ROWID;

INSERT INTO main.body_objects (hash, base, depth, size, payload)
SELECT hash, base, depth, size, payload FROM main.body_objects_v9;
INSERT INTO main.request_bodies (request_id, slot, body_hash, flags)
SELECT request_id, slot, body_hash, flags FROM main.request_bodies_v9;

DROP TABLE main.request_bodies_v9;
DROP TABLE main.body_objects_v9;
CREATE INDEX main.idx_body_objects_base ON body_objects(base) WHERE base IS NOT NULL;
CREATE INDEX main.idx_request_bodies_hash ON request_bodies(body_hash);
