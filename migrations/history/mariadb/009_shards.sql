CREATE TABLE coordination_shards (
  shard_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
  identity char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  state varchar(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  CONSTRAINT shards_state CHECK (state IN ('active','draining','detached'))
);
CREATE TABLE coordination_shard_audit (
  event_id char(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
  shard_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  actor_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  action varchar(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  at_us bigint NOT NULL
);
CREATE TABLE coordination_shard_identity (
  singleton boolean PRIMARY KEY,
  shard_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  identity char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  CONSTRAINT shard_identity_singleton CHECK (singleton=1)
);
