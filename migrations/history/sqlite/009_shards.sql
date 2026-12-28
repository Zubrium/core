CREATE TABLE coordination_shards (
  shard_id text PRIMARY KEY NOT NULL,
  identity text NOT NULL,
  state text NOT NULL,
  CONSTRAINT shards_state CHECK (state IN ('active','draining','detached'))
);
CREATE TABLE coordination_shard_audit (
  event_id text PRIMARY KEY NOT NULL, shard_id text NOT NULL, actor_id text NOT NULL,
  action text NOT NULL, at_us integer NOT NULL
);
CREATE TABLE coordination_shard_identity (
  singleton integer PRIMARY KEY,
  shard_id text NOT NULL, identity text NOT NULL,
  CONSTRAINT shard_identity_singleton CHECK (singleton=1)
);
