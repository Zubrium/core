CREATE TABLE files_replica_targets (
  object_id char(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  target_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  confirmed boolean NOT NULL,
  generation bigint NOT NULL,
  CONSTRAINT replica_targets_generation CHECK (generation > 0),
  PRIMARY KEY (object_id, target_id),
  CONSTRAINT replica_targets_object_fkey FOREIGN KEY (object_id) REFERENCES files_objects(id) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT replica_targets_id CHECK (length(target_id) BETWEEN 1 AND 64 AND confirmed IN (0,1))
) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
