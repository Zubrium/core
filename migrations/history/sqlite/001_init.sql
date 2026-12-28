CREATE TABLE core_schema_migrations (version TEXT PRIMARY KEY, format_id TEXT NOT NULL, checksum TEXT NOT NULL, schema_fingerprint TEXT NOT NULL, applied_at TEXT NOT NULL, revision TEXT NOT NULL);

CREATE TABLE access_users (
  id TEXT PRIMARY KEY CHECK(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*'),
  name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 200 AND trim(name)=name),
  active INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)),
  can_manage_administrators INTEGER NOT NULL DEFAULT 0 CHECK(can_manage_administrators IN (0,1)),
  access_epoch INTEGER NOT NULL DEFAULT 1 CHECK(access_epoch>0),
  created_at TEXT NOT NULL DEFAULT (core_now())
);

CREATE TABLE access_bootstrap (
  singleton INTEGER PRIMARY KEY DEFAULT 1 CHECK(singleton=1),
  user_id TEXT NOT NULL REFERENCES access_users(id)
);

CREATE TABLE access_credentials (
  id TEXT PRIMARY KEY CHECK(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*'),
  user_id TEXT NOT NULL REFERENCES access_users(id),
  secret_hash BLOB NOT NULL CHECK(length(secret_hash)=32),
  expires_at TEXT,
  revoked_at TEXT,
  created_at TEXT NOT NULL DEFAULT (core_now())
);

CREATE TABLE access_sessions (
  id TEXT PRIMARY KEY CHECK(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*'),
  credential_id TEXT NOT NULL REFERENCES access_credentials(id) ON DELETE CASCADE,
  token_hash BLOB NOT NULL CHECK(length(token_hash)=32),
  created_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL,
  idle_expires_at TEXT NOT NULL,
  absolute_expires_at TEXT NOT NULL,
  revoked_at TEXT,
  CHECK(created_at<=last_seen_at),
  CHECK(last_seen_at<absolute_expires_at),
  CHECK(idle_expires_at<=absolute_expires_at),
  CHECK(created_at<absolute_expires_at)
);

CREATE TABLE access_groups (
  group_key TEXT PRIMARY KEY CHECK(length(group_key) BETWEEN 1 AND 64 AND substr(group_key,1,1) GLOB '[a-z]' AND group_key NOT GLOB '*[^a-z0-9_-]*'),
  active INTEGER NOT NULL DEFAULT 0 CHECK(active IN (0,1))
);

CREATE TABLE access_grants (
  user_id TEXT NOT NULL REFERENCES access_users(id) ON DELETE CASCADE,
  group_key TEXT NOT NULL REFERENCES access_groups(group_key),
  access_level INTEGER NOT NULL CHECK(access_level BETWEEN 0 AND 2),
  PRIMARY KEY(user_id,group_key)
);

CREATE TABLE files_objects (
  id TEXT PRIMARY KEY CHECK(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*'),
  object_key TEXT NOT NULL CHECK(length(object_key)=36 AND length(replace(object_key,'-',''))=32 AND substr(object_key,9,1)='-' AND substr(object_key,14,1)='-' AND substr(object_key,19,1)='-' AND substr(object_key,24,1)='-' AND object_key NOT GLOB '*[^0-9a-f-]*'),
  metadata TEXT NOT NULL CHECK(json_valid(metadata) AND json_type(metadata)='object'),
  content_type TEXT NOT NULL CHECK(length(content_type) BETWEEN 3 AND 255),
  size_bytes INTEGER NOT NULL CHECK(size_bytes>=0),
  sha256 BLOB CHECK(sha256 IS NULL OR length(sha256)=32),
  revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>0),
  state TEXT NOT NULL CHECK(state IN ('pending','ready','deleting','failed')),
  updated_at TEXT NOT NULL DEFAULT (core_now()),
  CHECK(state<>'ready' OR sha256 IS NOT NULL)
);

CREATE TABLE files_memberships (
  object_id TEXT NOT NULL REFERENCES files_objects(id) ON DELETE CASCADE,
  group_key TEXT NOT NULL REFERENCES access_groups(group_key),
  PRIMARY KEY(object_id,group_key)
);

CREATE TABLE uploads_requests (
  user_id TEXT NOT NULL REFERENCES access_users(id),
  request_key TEXT NOT NULL CHECK(length(request_key)=36 AND length(replace(request_key,'-',''))=32 AND substr(request_key,9,1)='-' AND substr(request_key,14,1)='-' AND substr(request_key,19,1)='-' AND substr(request_key,24,1)='-' AND request_key NOT GLOB '*[^0-9a-f-]*'),
  request_hash BLOB NOT NULL CHECK(length(request_hash)=32),
  object_id TEXT REFERENCES files_objects(id) ON DELETE SET NULL,
  state TEXT NOT NULL CHECK(state IN ('pending','ready','failed','deleted')),
  updated_at TEXT NOT NULL DEFAULT (core_now()),
  PRIMARY KEY(user_id,request_key)
);

CREATE TABLE uploads_staged (
  id TEXT PRIMARY KEY CHECK(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*'),
  object_key TEXT NOT NULL CHECK(length(object_key)=36 AND length(replace(object_key,'-',''))=32 AND substr(object_key,9,1)='-' AND substr(object_key,14,1)='-' AND substr(object_key,19,1)='-' AND substr(object_key,24,1)='-' AND object_key NOT GLOB '*[^0-9a-f-]*'),
  user_id TEXT NOT NULL REFERENCES access_users(id),
  group_keys TEXT NOT NULL CHECK(json_valid(group_keys) AND json_type(group_keys)='array' AND json_array_length(group_keys)>0),
  size_bytes INTEGER NOT NULL CHECK(size_bytes>=0),
  sha256 BLOB NOT NULL CHECK(length(sha256)=32),
  state TEXT NOT NULL CHECK(state IN ('pending','ready','deleting','failed')),
  updated_at TEXT NOT NULL DEFAULT (core_now())
);

CREATE TABLE file_index_sets (
  id TEXT PRIMARY KEY CHECK(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*'),
  namespace TEXT NOT NULL CHECK(length(namespace) BETWEEN 1 AND 64 AND substr(namespace,1,1) GLOB '[a-z]' AND namespace NOT GLOB '*[^a-z0-9-]*'),
  name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 200 AND trim(name)=name),
  management_group TEXT NOT NULL REFERENCES access_groups(group_key),
  revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>0),
  created_at TEXT NOT NULL DEFAULT (core_now()),
  updated_at TEXT NOT NULL DEFAULT (core_now())
);

CREATE TABLE file_index_members (
  set_id TEXT NOT NULL REFERENCES file_index_sets(id) ON DELETE CASCADE,
  object_id TEXT NOT NULL REFERENCES files_objects(id) ON DELETE CASCADE,
  PRIMARY KEY(set_id,object_id)
);

CREATE TABLE data_revision_seq (singleton INTEGER PRIMARY KEY CHECK(singleton=1), value INTEGER NOT NULL CHECK(value>=0));

INSERT INTO data_revision_seq(singleton,value) VALUES(1,0);

CREATE TABLE data_records (
  engine_id TEXT NOT NULL CHECK(length(engine_id) BETWEEN 1 AND 64 AND substr(engine_id,1,1) GLOB '[a-z]' AND engine_id NOT GLOB '*[^a-z0-9.-]*'),
  namespace TEXT NOT NULL CHECK(length(namespace) BETWEEN 1 AND 255 AND substr(namespace,1,1) GLOB '[a-z]' AND namespace NOT GLOB '*[^a-z0-9_/-]*' AND namespace NOT GLOB '*/[^a-z]*' AND namespace NOT GLOB '*/' AND namespace NOT GLOB '//*'),
  scope_type TEXT NOT NULL CHECK(length(scope_type) BETWEEN 1 AND 32 AND substr(scope_type,1,1) GLOB '[a-z]' AND scope_type NOT GLOB '*[^a-z0-9_-]*'),
  scope_id TEXT NOT NULL CHECK(length(scope_id) BETWEEN 1 AND 256),
  record_key TEXT NOT NULL CHECK(length(record_key) BETWEEN 1 AND 256),
  payload TEXT NOT NULL CHECK(json_valid(payload) AND json_type(payload)='object'),
  payload_version INTEGER NOT NULL CHECK(payload_version>0),
  index_data TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(index_data) AND json_type(index_data)='object'),
  revision INTEGER NOT NULL CHECK(revision>0),
  expires_at TEXT,
  created_at TEXT NOT NULL DEFAULT (core_now()),
  updated_at TEXT NOT NULL DEFAULT (core_now()),
  PRIMARY KEY(engine_id,namespace,scope_type,scope_id,record_key)
);

CREATE TABLE coordination_runtime (
  singleton INTEGER PRIMARY KEY DEFAULT 1 CHECK(singleton=1),
  fingerprint TEXT NOT NULL CHECK(length(fingerprint)=64 AND fingerprint NOT GLOB '*[^a-f0-9]*'),
  epoch INTEGER NOT NULL CHECK(epoch>0)
);

CREATE TABLE coordination_instances (
  instance_id TEXT PRIMARY KEY CHECK(length(instance_id)=36 AND length(replace(instance_id,'-',''))=32 AND substr(instance_id,9,1)='-' AND substr(instance_id,14,1)='-' AND substr(instance_id,19,1)='-' AND substr(instance_id,24,1)='-' AND instance_id NOT GLOB '*[^0-9a-f-]*'),
  config_epoch INTEGER NOT NULL CHECK(config_epoch>0),
  lease_until TEXT NOT NULL
);

CREATE TABLE coordination_workflows (
  workflow_id TEXT PRIMARY KEY CHECK(length(workflow_id)=36 AND length(replace(workflow_id,'-',''))=32 AND substr(workflow_id,9,1)='-' AND substr(workflow_id,14,1)='-' AND substr(workflow_id,19,1)='-' AND substr(workflow_id,24,1)='-' AND workflow_id NOT GLOB '*[^0-9a-f-]*'),
  root_task_id TEXT NOT NULL CHECK(length(root_task_id)=36 AND length(replace(root_task_id,'-',''))=32 AND substr(root_task_id,9,1)='-' AND substr(root_task_id,14,1)='-' AND substr(root_task_id,19,1)='-' AND substr(root_task_id,24,1)='-' AND root_task_id NOT GLOB '*[^0-9a-f-]*'),
  owner_class_id TEXT NOT NULL CHECK(length(owner_class_id) BETWEEN 1 AND 64 AND substr(owner_class_id,1,1) GLOB '[a-z]' AND owner_class_id NOT GLOB '*[^a-z0-9.-]*'),
  idempotency_key TEXT NOT NULL CHECK(length(idempotency_key) BETWEEN 1 AND 256),
  input_hash BLOB NOT NULL CHECK(length(input_hash)=32),
  config_epoch INTEGER NOT NULL CHECK(config_epoch>0),
  state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','failed','cancelled')),
  result TEXT CHECK(result IS NULL OR (json_valid(result) AND json_type(result)='object')),
  created_at TEXT NOT NULL DEFAULT (core_now()),
  updated_at TEXT NOT NULL DEFAULT (core_now()),
  expires_at TEXT
);

CREATE TABLE coordination_tasks (
  task_id TEXT PRIMARY KEY CHECK(length(task_id)=36 AND length(replace(task_id,'-',''))=32 AND substr(task_id,9,1)='-' AND substr(task_id,14,1)='-' AND substr(task_id,19,1)='-' AND substr(task_id,24,1)='-' AND task_id NOT GLOB '*[^0-9a-f-]*'),
  workflow_id TEXT NOT NULL REFERENCES coordination_workflows(workflow_id) ON DELETE CASCADE,
  task_kind TEXT NOT NULL CHECK(task_kind IN ('operation','join')),
  task_class_id TEXT CHECK(task_class_id IS NULL OR (length(task_class_id) BETWEEN 1 AND 64 AND substr(task_class_id,1,1) GLOB '[a-z]' AND task_class_id NOT GLOB '*[^a-z0-9.-]*')),
  operation_id TEXT CHECK(operation_id IS NULL OR (length(operation_id) BETWEEN 1 AND 128 AND substr(operation_id,1,1) GLOB '[a-z]' AND operation_id NOT GLOB '*[^a-z0-9._/-]*')),
  contract_version INTEGER CHECK(contract_version IS NULL OR contract_version>0),
  parent_task_id TEXT CHECK(parent_task_id IS NULL OR (length(parent_task_id)=36 AND length(replace(parent_task_id,'-',''))=32 AND substr(parent_task_id,9,1)='-' AND substr(parent_task_id,14,1)='-' AND substr(parent_task_id,19,1)='-' AND substr(parent_task_id,24,1)='-' AND parent_task_id NOT GLOB '*[^0-9a-f-]*')),
  emission_key TEXT CHECK(emission_key IS NULL OR length(emission_key) BETWEEN 1 AND 256),
  payload TEXT NOT NULL CHECK(json_valid(payload) AND json_type(payload)='object'),
  result TEXT CHECK(result IS NULL OR (json_valid(result) AND json_type(result)='object')),
  state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','failed','cancelled','skipped')),
  attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts>=0),
  max_attempts INTEGER NOT NULL CHECK(max_attempts BETWEEN 1 AND 100),
  available_at TEXT NOT NULL DEFAULT (core_now()),
  lease_owner TEXT CHECK(lease_owner IS NULL OR (length(lease_owner)=36 AND length(replace(lease_owner,'-',''))=32 AND substr(lease_owner,9,1)='-' AND substr(lease_owner,14,1)='-' AND substr(lease_owner,19,1)='-' AND substr(lease_owner,24,1)='-' AND lease_owner NOT GLOB '*[^0-9a-f-]*')),
  lease_until TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0 CHECK(fencing_token>=0),
  config_epoch INTEGER NOT NULL CHECK(config_epoch>0),
  error_code TEXT CHECK(error_code IS NULL OR (length(error_code) BETWEEN 1 AND 128 AND substr(error_code,1,1) GLOB '[a-z]' AND error_code NOT GLOB '*[^a-z0-9._-]*')),
  created_at TEXT NOT NULL DEFAULT (core_now()),
  updated_at TEXT NOT NULL DEFAULT (core_now()),
  FOREIGN KEY(workflow_id,parent_task_id) REFERENCES coordination_tasks(workflow_id,task_id),
  CHECK((task_kind='operation' AND task_class_id IS NOT NULL AND operation_id IS NOT NULL AND contract_version IS NOT NULL) OR (task_kind='join' AND task_class_id IS NULL AND operation_id IS NULL AND contract_version IS NULL)),
  CHECK((parent_task_id IS NULL AND emission_key IS NULL) OR (parent_task_id IS NOT NULL AND emission_key IS NOT NULL)),
  CHECK((state='running' AND lease_owner IS NOT NULL AND lease_until IS NOT NULL) OR (state<>'running' AND lease_owner IS NULL AND lease_until IS NULL))
);

CREATE TABLE coordination_dependencies (
  workflow_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  depends_on TEXT NOT NULL,
  PRIMARY KEY(workflow_id,task_id,depends_on),
  FOREIGN KEY(workflow_id,task_id) REFERENCES coordination_tasks(workflow_id,task_id) ON DELETE CASCADE,
  FOREIGN KEY(workflow_id,depends_on) REFERENCES coordination_tasks(workflow_id,task_id) ON DELETE CASCADE,
  CHECK(task_id<>depends_on)
);

CREATE INDEX credentials_active_user_idx ON access_credentials(user_id) WHERE revoked_at IS NULL;

CREATE INDEX dependencies_parent_idx ON coordination_dependencies(workflow_id,depends_on,task_id);

CREATE INDEX grants_group_lookup_idx ON access_grants(group_key,user_id,access_level);

CREATE INDEX instances_lease_idx ON coordination_instances(lease_until);

CREATE INDEX members_object_lookup_idx ON file_index_members(object_id,set_id);

CREATE INDEX memberships_group_cursor_idx ON files_memberships(group_key,object_id);

CREATE INDEX objects_pending_idx ON files_objects(updated_at,id) WHERE state IN ('pending','deleting','failed');

CREATE INDEX objects_ready_cursor_idx ON files_objects(id) WHERE state='ready';

CREATE INDEX records_expiry_idx ON data_records(engine_id,namespace,scope_type,scope_id,expires_at,record_key) WHERE expires_at IS NOT NULL;

CREATE INDEX requests_cleanup_idx ON uploads_requests(state,updated_at) WHERE state IN ('pending','failed');

CREATE INDEX sessions_credential_idx ON access_sessions(credential_id);

CREATE INDEX sessions_expiry_idx ON access_sessions(idle_expires_at,absolute_expires_at) WHERE revoked_at IS NULL;

CREATE INDEX sessions_revoked_idx ON access_sessions(revoked_at) WHERE revoked_at IS NOT NULL;

CREATE INDEX staged_cleanup_idx ON uploads_staged(state,updated_at);

CREATE INDEX tasks_claim_idx ON coordination_tasks(state,available_at,created_at) WHERE state='queued' AND task_kind='operation';

CREATE UNIQUE INDEX tasks_emission_idempotency_idx ON coordination_tasks(workflow_id,parent_task_id,emission_key) WHERE parent_task_id IS NOT NULL;

CREATE INDEX tasks_lease_idx ON coordination_tasks(lease_until) WHERE state='running';

CREATE INDEX tasks_workflow_idx ON coordination_tasks(workflow_id,created_at,task_id);

CREATE INDEX workflows_expiry_idx ON coordination_workflows(expires_at) WHERE expires_at IS NOT NULL;

CREATE INDEX workflows_state_idx ON coordination_workflows(state,updated_at);

CREATE UNIQUE INDEX access_bootstrap_user_id ON access_bootstrap(user_id);

CREATE UNIQUE INDEX access_credentials_secret_hash ON access_credentials(secret_hash);

CREATE UNIQUE INDEX access_sessions_token_hash ON access_sessions(token_hash);

CREATE UNIQUE INDEX files_objects_object_key ON files_objects(object_key);

CREATE UNIQUE INDEX uploads_staged_object_key ON uploads_staged(object_key);

CREATE UNIQUE INDEX file_index_sets_namespace_name ON file_index_sets(namespace,name);

CREATE UNIQUE INDEX coordination_workflows_owner_class_id_idempotency_key ON coordination_workflows(owner_class_id,idempotency_key);

CREATE UNIQUE INDEX coordination_tasks_workflow_id_task_id ON coordination_tasks(workflow_id,task_id);

CREATE TABLE coordination_transfer_state (
  singleton integer NOT NULL,
  PRIMARY KEY (singleton),
  CONSTRAINT transfer_state_singleton CHECK (singleton = 1)
);

CREATE TABLE coordination_placements (
  engine_id text NOT NULL,
  namespace text NOT NULL,
  generation integer NOT NULL,
  manifest text NOT NULL,
  PRIMARY KEY (engine_id, namespace)
);

CREATE TABLE coordination_partition_streams (
  migration_id text NOT NULL,
  descriptor text NOT NULL,
  last_sequence integer NOT NULL,
  applied_sequence integer NOT NULL,
  copy_cursor text NOT NULL,
  copy_complete integer NOT NULL,
  PRIMARY KEY (migration_id)
);

CREATE TABLE coordination_partition_journal (
  migration_id text NOT NULL,
  sequence integer NOT NULL,
  change_data text NOT NULL,
  PRIMARY KEY (migration_id, sequence)
);

CREATE TABLE coordination_partition_fences (
  engine_id text NOT NULL,
  namespace text NOT NULL,
  partition_id integer NOT NULL,
  generation integer NOT NULL,
  state text NOT NULL,
  migration_id text NOT NULL,
  PRIMARY KEY (engine_id, namespace, partition_id)
);

CREATE TABLE coordination_partition_migrations (
  migration_id text NOT NULL,
  descriptor text NOT NULL,
  phase text NOT NULL,
  PRIMARY KEY (migration_id)
);

CREATE TABLE coordination_partition_claims (
  engine_id text NOT NULL,
  namespace text NOT NULL,
  partition_id integer NOT NULL,
  migration_id text NOT NULL,
  PRIMARY KEY (engine_id, namespace, partition_id)
);
