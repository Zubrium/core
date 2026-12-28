CREATE TABLE files.replica_targets (
  object_id uuid NOT NULL,
  target_id text NOT NULL,
  confirmed boolean NOT NULL,
  generation bigint NOT NULL,
  CONSTRAINT replica_targets_generation CHECK (generation > 0),
  PRIMARY KEY (object_id, target_id),
  CONSTRAINT replica_targets_object_fkey FOREIGN KEY (object_id) REFERENCES files.objects(id) ON DELETE CASCADE,
  CONSTRAINT replica_targets_id CHECK (length(target_id) BETWEEN 1 AND 64)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON files.replica_targets TO zubrium_core_runtime;
