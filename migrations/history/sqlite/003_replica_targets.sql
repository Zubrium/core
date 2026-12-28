CREATE TABLE files_replica_targets (
  object_id text NOT NULL,
  target_id text NOT NULL,
  confirmed integer NOT NULL,
  generation integer NOT NULL,
  CONSTRAINT replica_targets_generation CHECK (generation > 0),
  PRIMARY KEY (object_id, target_id),
  CONSTRAINT replica_targets_object_fkey FOREIGN KEY (object_id) REFERENCES files_objects(id) ON DELETE CASCADE,
  CONSTRAINT replica_targets_id CHECK (length(target_id) BETWEEN 1 AND 64 AND confirmed IN (0,1))
);
