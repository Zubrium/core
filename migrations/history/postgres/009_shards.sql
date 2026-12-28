CREATE TABLE coordination.shards (
  shard_id text PRIMARY KEY,
  identity text NOT NULL,
  state text NOT NULL,
  CONSTRAINT shards_state CHECK (state IN ('active','draining','detached'))
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.shards TO zubrium_core_runtime;
CREATE TABLE coordination.shard_audit (
  event_id text PRIMARY KEY, shard_id text NOT NULL, actor_id text NOT NULL,
  action text NOT NULL, at_us bigint NOT NULL
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.shard_audit TO zubrium_core_runtime;
CREATE TABLE coordination.shard_identity (
  singleton boolean PRIMARY KEY,
  shard_id text NOT NULL, identity text NOT NULL,
  CONSTRAINT shard_identity_singleton CHECK (singleton)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.shard_identity TO zubrium_core_runtime;
