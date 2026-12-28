CREATE SCHEMA access;

CREATE SCHEMA files;

CREATE SCHEMA uploads;

CREATE SCHEMA file_index;

CREATE SCHEMA data;

CREATE SCHEMA coordination;

CREATE TABLE access.users (
  id uuid PRIMARY KEY,
  name text NOT NULL CHECK (length(name) BETWEEN 1 AND 200 AND btrim(name) = name),
  active boolean NOT NULL DEFAULT true,
  can_manage_administrators boolean NOT NULL DEFAULT false,
  access_epoch bigint NOT NULL DEFAULT 1 CHECK (access_epoch > 0),
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE access.bootstrap (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  user_id uuid NOT NULL UNIQUE REFERENCES access.users(id)
);

CREATE TABLE access.credentials (
  id uuid PRIMARY KEY,
  user_id uuid NOT NULL REFERENCES access.users(id),
  secret_hash bytea NOT NULL UNIQUE CHECK (octet_length(secret_hash) = 32),
  expires_at timestamptz,
  revoked_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE access.sessions (
  id uuid PRIMARY KEY,
  credential_id uuid NOT NULL REFERENCES access.credentials(id) ON DELETE CASCADE,
  token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
  created_at timestamptz NOT NULL,
  last_seen_at timestamptz NOT NULL,
  idle_expires_at timestamptz NOT NULL,
  absolute_expires_at timestamptz NOT NULL,
  revoked_at timestamptz,
  CHECK (created_at <= last_seen_at),
  CHECK (last_seen_at < absolute_expires_at),
  CHECK (idle_expires_at <= absolute_expires_at),
  CHECK (created_at < absolute_expires_at)
);

CREATE TABLE access.groups (
  group_key text PRIMARY KEY CHECK (group_key ~ '^[a-z][a-z0-9_-]{0,63}$'),
  active boolean NOT NULL DEFAULT false
);

CREATE TABLE access.grants (
  user_id uuid NOT NULL REFERENCES access.users(id) ON DELETE CASCADE,
  group_key text NOT NULL REFERENCES access.groups(group_key),
  access_level smallint NOT NULL CHECK (access_level BETWEEN 0 AND 2),
  PRIMARY KEY (user_id, group_key)
);

CREATE TABLE files.objects (
  id uuid PRIMARY KEY,
  object_key uuid NOT NULL UNIQUE,
  metadata jsonb NOT NULL CHECK (jsonb_typeof(metadata) = 'object'),
  content_type text NOT NULL CHECK (length(content_type) BETWEEN 3 AND 255),
  size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
  sha256 bytea CHECK (sha256 IS NULL OR octet_length(sha256) = 32),
  revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
  state text NOT NULL CHECK (state IN ('pending', 'ready', 'deleting', 'failed')),
  updated_at timestamptz NOT NULL DEFAULT now(),
  CHECK (state <> 'ready' OR sha256 IS NOT NULL)
);

CREATE TABLE files.memberships (
  object_id uuid NOT NULL REFERENCES files.objects(id) ON DELETE CASCADE,
  group_key text NOT NULL REFERENCES access.groups(group_key),
  PRIMARY KEY (object_id, group_key)
);

CREATE TABLE uploads.requests (
  user_id uuid NOT NULL REFERENCES access.users(id),
  request_key uuid NOT NULL,
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
  object_id uuid REFERENCES files.objects(id) ON DELETE SET NULL,
  state text NOT NULL CHECK (state IN ('pending', 'ready', 'failed', 'deleted')),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, request_key)
);

CREATE TABLE uploads.staged (
  id uuid PRIMARY KEY,
  object_key uuid NOT NULL UNIQUE,
  user_id uuid NOT NULL REFERENCES access.users(id),
  group_keys text[] NOT NULL CHECK (cardinality(group_keys) > 0),
  size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
  sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
  state text NOT NULL CHECK (state IN ('pending', 'ready', 'deleting', 'failed')),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE file_index.sets (
  id uuid PRIMARY KEY,
  namespace text NOT NULL CHECK (namespace ~ '^[a-z][a-z0-9-]{0,63}$'),
  name text NOT NULL CHECK (length(name) BETWEEN 1 AND 200 AND btrim(name) = name),
  management_group text NOT NULL REFERENCES access.groups(group_key),
  revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (namespace, name)
);

CREATE TABLE file_index.members (
  set_id uuid NOT NULL REFERENCES file_index.sets(id) ON DELETE CASCADE,
  object_id uuid NOT NULL REFERENCES files.objects(id) ON DELETE CASCADE,
  PRIMARY KEY (set_id, object_id)
);

CREATE SEQUENCE data.revision_seq AS bigint;

CREATE TABLE data.records (
  engine_id text NOT NULL CHECK (engine_id ~ '^[a-z][a-z0-9.-]{0,63}$'),
  namespace text NOT NULL CHECK (length(namespace) <= 255 AND namespace ~ '^[a-z][a-z0-9_-]{0,63}(/[a-z][a-z0-9_-]{0,63})*$'),
  scope_type text NOT NULL CHECK (scope_type ~ '^[a-z][a-z0-9_-]{0,31}$'),
  scope_id text NOT NULL CHECK (length(scope_id) BETWEEN 1 AND 256),
  record_key text NOT NULL CHECK (length(record_key) BETWEEN 1 AND 256),
  payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
  payload_version integer NOT NULL CHECK (payload_version > 0),
  index_data jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(index_data) = 'object'),
  revision bigint NOT NULL DEFAULT nextval('data.revision_seq') CHECK (revision > 0),
  expires_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (engine_id, namespace, scope_type, scope_id, record_key)
);

CREATE TABLE coordination.runtime (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  fingerprint text NOT NULL CHECK (fingerprint ~ '^[a-f0-9]{64}$'),
  epoch bigint NOT NULL CHECK (epoch > 0)
);

CREATE TABLE coordination.instances (
  instance_id uuid PRIMARY KEY,
  config_epoch bigint NOT NULL CHECK (config_epoch > 0),
  lease_until timestamptz NOT NULL
);

CREATE TABLE coordination.workflows (
  workflow_id uuid PRIMARY KEY,
  root_task_id uuid NOT NULL,
  owner_class_id text NOT NULL CHECK (owner_class_id ~ '^[a-z][a-z0-9.-]{0,63}$'),
  idempotency_key text NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 256),
  input_hash bytea NOT NULL CHECK (octet_length(input_hash) = 32),
  config_epoch bigint NOT NULL CHECK (config_epoch > 0),
  state text NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  result jsonb CHECK (result IS NULL OR jsonb_typeof(result) = 'object'),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz,
  UNIQUE (owner_class_id, idempotency_key)
);

CREATE TABLE coordination.tasks (
  task_id uuid PRIMARY KEY,
  workflow_id uuid NOT NULL REFERENCES coordination.workflows(workflow_id) ON DELETE CASCADE,
  task_kind text NOT NULL CHECK (task_kind IN ('operation', 'join')),
  task_class_id text CHECK (task_class_id ~ '^[a-z][a-z0-9.-]{0,63}$'),
  operation_id text CHECK (operation_id ~ '^[a-z][a-z0-9._/-]{0,127}$'),
  contract_version integer CHECK (contract_version > 0),
  parent_task_id uuid,
  emission_key text CHECK (emission_key IS NULL OR length(emission_key) BETWEEN 1 AND 256),
  payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
  result jsonb CHECK (result IS NULL OR jsonb_typeof(result) = 'object'),
  state text NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled', 'skipped')),
  attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts integer NOT NULL CHECK (max_attempts BETWEEN 1 AND 100),
  available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  lease_owner uuid,
  lease_until timestamptz,
  fencing_token bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
  config_epoch bigint NOT NULL CHECK (config_epoch > 0),
  error_code text CHECK (error_code IS NULL OR error_code ~ '^[a-z][a-z0-9._-]{0,127}$'),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (workflow_id, task_id),
  FOREIGN KEY (workflow_id, parent_task_id) REFERENCES coordination.tasks(workflow_id, task_id),
  CHECK ((task_kind = 'operation' AND task_class_id IS NOT NULL AND operation_id IS NOT NULL AND contract_version IS NOT NULL)
    OR (task_kind = 'join' AND task_class_id IS NULL AND operation_id IS NULL AND contract_version IS NULL)),
  CHECK ((parent_task_id IS NULL AND emission_key IS NULL) OR (parent_task_id IS NOT NULL AND emission_key IS NOT NULL)),
  CHECK ((state = 'running' AND lease_owner IS NOT NULL AND lease_until IS NOT NULL)
    OR (state <> 'running' AND lease_owner IS NULL AND lease_until IS NULL))
);

CREATE TABLE coordination.dependencies (
  workflow_id uuid NOT NULL,
  task_id uuid NOT NULL,
  depends_on uuid NOT NULL,
  PRIMARY KEY (workflow_id, task_id, depends_on),
  FOREIGN KEY (workflow_id, task_id) REFERENCES coordination.tasks(workflow_id, task_id) ON DELETE CASCADE,
  FOREIGN KEY (workflow_id, depends_on) REFERENCES coordination.tasks(workflow_id, task_id) ON DELETE CASCADE,
  CHECK (task_id <> depends_on)
);

CREATE INDEX credentials_active_user_idx ON access.credentials (user_id)
  WHERE revoked_at IS NULL;

CREATE INDEX dependencies_parent_idx ON coordination.dependencies (workflow_id, depends_on, task_id);

CREATE INDEX grants_group_lookup_idx ON access.grants (group_key, user_id, access_level);

CREATE INDEX instances_lease_idx ON coordination.instances (lease_until);

CREATE INDEX members_object_lookup_idx ON file_index.members (object_id, set_id);

CREATE INDEX memberships_group_cursor_idx ON files.memberships (group_key, object_id);

CREATE INDEX objects_metadata_idx ON files.objects USING gin (metadata jsonb_path_ops);

CREATE INDEX objects_pending_idx ON files.objects (updated_at, id) WHERE state IN ('pending', 'deleting', 'failed');

CREATE INDEX objects_ready_cursor_idx ON files.objects (id) WHERE state = 'ready';

CREATE INDEX records_expiry_idx ON data.records (engine_id, namespace, scope_type, scope_id, expires_at, record_key)
  WHERE expires_at IS NOT NULL;

CREATE INDEX records_indexes_gin_idx ON data.records USING gin (index_data jsonb_path_ops);

CREATE INDEX requests_cleanup_idx ON uploads.requests (state, updated_at)
  WHERE state IN ('pending', 'failed');

CREATE INDEX sessions_credential_idx ON access.sessions (credential_id);

CREATE INDEX sessions_expiry_idx ON access.sessions (idle_expires_at, absolute_expires_at)
  WHERE revoked_at IS NULL;

CREATE INDEX sessions_revoked_idx ON access.sessions (revoked_at) WHERE revoked_at IS NOT NULL;

CREATE INDEX staged_cleanup_idx ON uploads.staged (state, updated_at);

CREATE INDEX tasks_claim_idx ON coordination.tasks (state, available_at, created_at)
  WHERE state = 'queued' AND task_kind = 'operation';

CREATE UNIQUE INDEX tasks_emission_idempotency_idx ON coordination.tasks (workflow_id, parent_task_id, emission_key)
  WHERE parent_task_id IS NOT NULL;

CREATE INDEX tasks_lease_idx ON coordination.tasks (lease_until) WHERE state = 'running';

CREATE INDEX tasks_workflow_idx ON coordination.tasks (workflow_id, created_at, task_id);

CREATE INDEX workflows_expiry_idx ON coordination.workflows (expires_at) WHERE expires_at IS NOT NULL;

CREATE INDEX workflows_state_idx ON coordination.workflows (state, updated_at);

GRANT USAGE ON SCHEMA access, files, uploads, file_index, data, coordination TO zubrium_core_runtime;

GRANT SELECT, INSERT, UPDATE, DELETE ON
  access.users,
  access.bootstrap,
  access.credentials,
  access.sessions,
  access.groups,
  access.grants,
  files.objects,
  files.memberships,
  uploads.requests,
  uploads.staged,
  file_index.sets,
  file_index.members,
  data.records,
  coordination.runtime,
  coordination.instances,
  coordination.workflows,
  coordination.tasks,
  coordination.dependencies
TO zubrium_core_runtime;

GRANT USAGE, SELECT ON SEQUENCE data.revision_seq TO zubrium_core_runtime;

CREATE TABLE coordination.transfer_state (
  singleton boolean PRIMARY KEY CONSTRAINT transfer_state_singleton CHECK (singleton)
);

GRANT SELECT ON coordination.transfer_state TO zubrium_core_runtime;

CREATE TABLE coordination.schema_state (
  singleton boolean PRIMARY KEY CONSTRAINT schema_state_singleton CHECK (singleton),
  format_id text NOT NULL,
  fingerprint text NOT NULL CONSTRAINT schema_state_fingerprint CHECK (fingerprint ~ '^[a-f0-9]{64}$')
);

GRANT SELECT ON coordination.schema_state TO zubrium_core_runtime;

CREATE TABLE coordination.placements (
  engine_id text NOT NULL,
  namespace text NOT NULL,
  generation bigint NOT NULL,
  manifest text NOT NULL,
  PRIMARY KEY (engine_id, namespace)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.placements TO zubrium_core_runtime;

CREATE TABLE coordination.partition_streams (
  migration_id text NOT NULL,
  descriptor text NOT NULL,
  last_sequence bigint NOT NULL,
  applied_sequence bigint NOT NULL,
  copy_cursor text NOT NULL,
  copy_complete bigint NOT NULL,
  PRIMARY KEY (migration_id)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.partition_streams TO zubrium_core_runtime;

CREATE TABLE coordination.partition_journal (
  migration_id text NOT NULL,
  sequence bigint NOT NULL,
  change_data text NOT NULL,
  PRIMARY KEY (migration_id, sequence)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.partition_journal TO zubrium_core_runtime;

CREATE TABLE coordination.partition_fences (
  engine_id text NOT NULL,
  namespace text NOT NULL,
  partition_id bigint NOT NULL,
  generation bigint NOT NULL,
  state text NOT NULL,
  migration_id text NOT NULL,
  PRIMARY KEY (engine_id, namespace, partition_id)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.partition_fences TO zubrium_core_runtime;

-- Only the owner can advance the sequence. Runtime may request a monotonic
-- floor during partition import; allocators hold the matching shared lock.
CREATE FUNCTION data.ensure_revision_floor(floor_value bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE current_value bigint; called boolean;
BEGIN
  IF floor_value <= 0 OR floor_value = 9223372036854775807 THEN
    RAISE EXCEPTION 'invalid revision floor';
  END IF;
  PERFORM pg_advisory_xact_lock(734981031);
  SELECT last_value,is_called INTO current_value,called FROM data.revision_seq;
  IF floor_value > current_value OR (floor_value = current_value AND NOT called) THEN
    PERFORM setval('data.revision_seq'::regclass,floor_value,true);
  END IF;
  RETURN true;
END
$$;
REVOKE ALL ON FUNCTION data.ensure_revision_floor(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION data.ensure_revision_floor(bigint) TO zubrium_core_runtime;

CREATE TABLE coordination.partition_migrations (
  migration_id text NOT NULL,
  descriptor text NOT NULL,
  phase text NOT NULL,
  PRIMARY KEY (migration_id)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.partition_migrations TO zubrium_core_runtime;

CREATE TABLE coordination.partition_claims (
  engine_id text NOT NULL,
  namespace text NOT NULL,
  partition_id bigint NOT NULL,
  migration_id text NOT NULL,
  PRIMARY KEY (engine_id, namespace, partition_id)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.partition_claims TO zubrium_core_runtime;
