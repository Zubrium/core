-- Create "access_users" table
CREATE TABLE `access_users` (
  `id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `name` varchar(200) NOT NULL,
  `active` bool NOT NULL DEFAULT 1,
  `can_manage_administrators` bool NOT NULL DEFAULT 0,
  `access_epoch` bigint NOT NULL DEFAULT 1,
  `created_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`id`),
  CONSTRAINT `access_users_ck_01` CHECK (`access_epoch` > 0),
  CONSTRAINT `access_users_ck_02` CHECK (`active` in (0,1)),
  CONSTRAINT `access_users_ck_03` CHECK (`can_manage_administrators` in (0,1)),
  CONSTRAINT `access_users_ck_04` CHECK (`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `access_users_ck_05` CHECK (octet_length(`name`) between 1 and 200 and trim(`name`) = `name`)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "coordination_instances" table
CREATE TABLE `coordination_instances` (
  `instance_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `config_epoch` bigint NOT NULL,
  `lease_until` datetime(6) NOT NULL,
  PRIMARY KEY (`instance_id`),
  INDEX `instances_lease_idx` (`lease_until`),
  CONSTRAINT `coordination_instances_ck_01` CHECK (`config_epoch` > 0),
  CONSTRAINT `coordination_instances_ck_02` CHECK (`instance_id` is null or `instance_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "coordination_runtime" table
CREATE TABLE `coordination_runtime` (
  `singleton` bool NOT NULL DEFAULT 1,
  `fingerprint` varchar(64) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `epoch` bigint NOT NULL,
  PRIMARY KEY (`singleton`),
  CONSTRAINT `coordination_runtime_ck_01` CHECK (`singleton` in (0,1)),
  CONSTRAINT `coordination_runtime_ck_02` CHECK (`epoch` > 0),
  CONSTRAINT `coordination_runtime_ck_03` CHECK (`fingerprint` regexp '^[a-f0-9]{64}$'),
  CONSTRAINT `coordination_runtime_ck_04` CHECK (`singleton`)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "data_records" table
CREATE TABLE `data_records` (
  `engine_id` varchar(64) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `namespace` varchar(255) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `scope_type` varchar(32) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `scope_id` varchar(256) NOT NULL,
  `record_key` varchar(256) NOT NULL,
  `payload` longtext NOT NULL,
  `payload_version` int NOT NULL,
  `index_data` longtext NOT NULL DEFAULT '{}',
  `revision` bigint NOT NULL,
  `expires_at` datetime(6) NULL,
  `created_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  `updated_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`engine_id`, `namespace`, `scope_type`, `scope_id`, `record_key`),
  INDEX `records_expiry_idx` (`engine_id`, `namespace`, `scope_type`, `scope_id`, `expires_at`, `record_key`),
  CONSTRAINT `data_records_ck_01` CHECK (`engine_id` regexp '^[a-z][a-z0-9.-]{0,63}$'),
  CONSTRAINT `data_records_ck_02` CHECK (json_type(`index_data`) = 'OBJECT'),
  CONSTRAINT `data_records_ck_03` CHECK (octet_length(`namespace`) <= 255 and `namespace` regexp '^[a-z][a-z0-9_-]{0,63}(/[a-z][a-z0-9_-]{0,63})*$'),
  CONSTRAINT `data_records_ck_04` CHECK (json_type(`payload`) = 'OBJECT'),
  CONSTRAINT `data_records_ck_05` CHECK (`payload_version` > 0),
  CONSTRAINT `data_records_ck_06` CHECK (octet_length(`record_key`) between 1 and 256),
  CONSTRAINT `data_records_ck_07` CHECK (`revision` > 0),
  CONSTRAINT `data_records_ck_08` CHECK (octet_length(`scope_id`) between 1 and 256),
  CONSTRAINT `data_records_ck_09` CHECK (`scope_type` regexp '^[a-z][a-z0-9_-]{0,31}$')
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "data_revision_seq" table
CREATE TABLE `data_revision_seq` (
  `singleton` int NOT NULL,
  `value` bigint NOT NULL,
  PRIMARY KEY (`singleton`),
  CONSTRAINT `data_revision_seq_ck_01` CHECK (`singleton` = 1),
  CONSTRAINT `data_revision_seq_ck_02` CHECK (`value` >= 0)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "access_bootstrap" table
CREATE TABLE `access_bootstrap` (
  `singleton` bool NOT NULL DEFAULT 1,
  `user_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  PRIMARY KEY (`singleton`),
  UNIQUE INDEX `user_id` (`user_id`),
  CONSTRAINT `access_bootstrap_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `access_users` (`id`) ON UPDATE RESTRICT ON DELETE RESTRICT,
  CONSTRAINT `access_bootstrap_ck_01` CHECK (`singleton` in (0,1)),
  CONSTRAINT `access_bootstrap_ck_02` CHECK (`singleton`)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "access_credentials" table
CREATE TABLE `access_credentials` (
  `id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `user_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `secret_hash` varbinary(32) NOT NULL,
  `expires_at` datetime(6) NULL,
  `revoked_at` datetime(6) NULL,
  `created_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`id`),
  INDEX `credentials_active_user_idx` (`user_id`),
  UNIQUE INDEX `secret_hash` (`secret_hash`),
  CONSTRAINT `access_credentials_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `access_users` (`id`) ON UPDATE RESTRICT ON DELETE RESTRICT,
  CONSTRAINT `access_credentials_ck_01` CHECK (`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `access_credentials_ck_02` CHECK (octet_length(`secret_hash`) = 32)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "access_groups" table
CREATE TABLE `access_groups` (
  `group_key` varchar(64) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `active` bool NOT NULL DEFAULT 0,
  PRIMARY KEY (`group_key`),
  CONSTRAINT `access_groups_ck_01` CHECK (`active` in (0,1)),
  CONSTRAINT `access_groups_ck_02` CHECK (`group_key` regexp '^[a-z][a-z0-9_-]{0,63}$')
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "access_grants" table
CREATE TABLE `access_grants` (
  `user_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `group_key` varchar(64) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `access_level` smallint NOT NULL,
  PRIMARY KEY (`user_id`, `group_key`),
  INDEX `grants_group_lookup_idx` (`group_key`, `user_id`, `access_level`),
  CONSTRAINT `access_grants_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `access_users` (`id`) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT `access_grants_ibfk_2` FOREIGN KEY (`group_key`) REFERENCES `access_groups` (`group_key`) ON UPDATE RESTRICT ON DELETE RESTRICT,
  CONSTRAINT `access_grants_ck_01` CHECK (`access_level` between 0 and 2)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "access_sessions" table
CREATE TABLE `access_sessions` (
  `id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `credential_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `token_hash` varbinary(32) NOT NULL,
  `created_at` datetime(6) NOT NULL,
  `last_seen_at` datetime(6) NOT NULL,
  `idle_expires_at` datetime(6) NOT NULL,
  `absolute_expires_at` datetime(6) NOT NULL,
  `revoked_at` datetime(6) NULL,
  PRIMARY KEY (`id`),
  INDEX `sessions_credential_idx` (`credential_id`),
  INDEX `sessions_expiry_idx` (`idle_expires_at`, `absolute_expires_at`),
  INDEX `sessions_revoked_idx` (`revoked_at`),
  UNIQUE INDEX `token_hash` (`token_hash`),
  CONSTRAINT `access_sessions_ibfk_1` FOREIGN KEY (`credential_id`) REFERENCES `access_credentials` (`id`) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT `access_sessions_ck_01` CHECK (`created_at` <= `last_seen_at`),
  CONSTRAINT `access_sessions_ck_02` CHECK (`last_seen_at` < `absolute_expires_at`),
  CONSTRAINT `access_sessions_ck_03` CHECK (`idle_expires_at` <= `absolute_expires_at`),
  CONSTRAINT `access_sessions_ck_04` CHECK (`created_at` < `absolute_expires_at`),
  CONSTRAINT `access_sessions_ck_05` CHECK (`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `access_sessions_ck_06` CHECK (octet_length(`token_hash`) = 32)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "coordination_workflows" table
CREATE TABLE `coordination_workflows` (
  `workflow_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `root_task_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `owner_class_id` varchar(64) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `idempotency_key` varchar(256) NOT NULL,
  `input_hash` varbinary(32) NOT NULL,
  `config_epoch` bigint NOT NULL,
  `state` varchar(32) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `result` longtext NULL,
  `created_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  `updated_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  `expires_at` datetime(6) NULL,
  PRIMARY KEY (`workflow_id`),
  UNIQUE INDEX `owner_class_id` (`owner_class_id`, `idempotency_key`),
  INDEX `workflows_expiry_idx` (`expires_at`),
  INDEX `workflows_state_idx` (`state`, `updated_at`),
  CONSTRAINT `coordination_workflows_ck_01` CHECK (`config_epoch` > 0),
  CONSTRAINT `coordination_workflows_ck_02` CHECK (`workflow_id` is null or `workflow_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `coordination_workflows_ck_03` CHECK (`root_task_id` is null or `root_task_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `coordination_workflows_ck_04` CHECK (octet_length(`idempotency_key`) between 1 and 256),
  CONSTRAINT `coordination_workflows_ck_05` CHECK (octet_length(`input_hash`) = 32),
  CONSTRAINT `coordination_workflows_ck_06` CHECK (`owner_class_id` regexp '^[a-z][a-z0-9.-]{0,63}$'),
  CONSTRAINT `coordination_workflows_ck_07` CHECK (`result` is null or json_type(`result`) = 'OBJECT'),
  CONSTRAINT `coordination_workflows_ck_08` CHECK (`state` in ('queued','running','succeeded','failed','cancelled'))
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "coordination_tasks" table
CREATE TABLE `coordination_tasks` (
  `task_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `workflow_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `task_kind` varchar(32) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `task_class_id` varchar(64) CHARSET ascii NULL COLLATE ascii_bin,
  `operation_id` varchar(128) CHARSET ascii NULL COLLATE ascii_bin,
  `contract_version` int NULL,
  `parent_task_id` char(36) CHARSET ascii NULL COLLATE ascii_bin,
  `emission_key` varchar(256) NULL,
  `payload` longtext NOT NULL,
  `result` longtext NULL,
  `state` varchar(32) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `attempts` int NOT NULL DEFAULT 0,
  `max_attempts` int NOT NULL,
  `available_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  `lease_owner` char(36) CHARSET ascii NULL COLLATE ascii_bin,
  `lease_until` datetime(6) NULL,
  `fencing_token` bigint NOT NULL DEFAULT 0,
  `config_epoch` bigint NOT NULL,
  `error_code` varchar(128) CHARSET ascii NULL COLLATE ascii_bin,
  `created_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  `updated_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`task_id`),
  INDEX `tasks_claim_idx` (`state`, `available_at`, `created_at`),
  UNIQUE INDEX `tasks_emission_idempotency_idx` (`workflow_id`, `parent_task_id`, `emission_key`),
  INDEX `tasks_lease_idx` (`lease_until`),
  INDEX `tasks_workflow_idx` (`workflow_id`, `created_at`, `task_id`),
  UNIQUE INDEX `workflow_id` (`workflow_id`, `task_id`),
  CONSTRAINT `coordination_tasks_ibfk_1` FOREIGN KEY (`workflow_id`) REFERENCES `coordination_workflows` (`workflow_id`) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT `coordination_tasks_ibfk_2` FOREIGN KEY (`workflow_id`, `parent_task_id`) REFERENCES `coordination_tasks` (`workflow_id`, `task_id`) ON UPDATE RESTRICT ON DELETE RESTRICT,
  CONSTRAINT `coordination_tasks_ck_01` CHECK (`attempts` >= 0),
  CONSTRAINT `coordination_tasks_ck_02` CHECK (`config_epoch` > 0),
  CONSTRAINT `coordination_tasks_ck_03` CHECK (`task_kind` = 'operation' and `task_class_id` is not null and `operation_id` is not null and `contract_version` is not null or `task_kind` = 'join' and `task_class_id` is null and `operation_id` is null and `contract_version` is null),
  CONSTRAINT `coordination_tasks_ck_04` CHECK (`parent_task_id` is null and `emission_key` is null or `parent_task_id` is not null and `emission_key` is not null),
  CONSTRAINT `coordination_tasks_ck_05` CHECK (`state` = 'running' and `lease_owner` is not null and `lease_until` is not null or `state` <> 'running' and `lease_owner` is null and `lease_until` is null),
  CONSTRAINT `coordination_tasks_ck_06` CHECK (`task_id` is null or `task_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `coordination_tasks_ck_07` CHECK (`lease_owner` is null or `lease_owner` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `coordination_tasks_ck_08` CHECK (`contract_version` > 0),
  CONSTRAINT `coordination_tasks_ck_09` CHECK (`emission_key` is null or octet_length(`emission_key`) between 1 and 256),
  CONSTRAINT `coordination_tasks_ck_10` CHECK (`error_code` is null or `error_code` regexp '^[a-z][a-z0-9._-]{0,127}$'),
  CONSTRAINT `coordination_tasks_ck_11` CHECK (`fencing_token` >= 0),
  CONSTRAINT `coordination_tasks_ck_12` CHECK (`max_attempts` between 1 and 100),
  CONSTRAINT `coordination_tasks_ck_13` CHECK (`operation_id` regexp '^[a-z][a-z0-9._/-]{0,127}$'),
  CONSTRAINT `coordination_tasks_ck_14` CHECK (json_type(`payload`) = 'OBJECT'),
  CONSTRAINT `coordination_tasks_ck_15` CHECK (`result` is null or json_type(`result`) = 'OBJECT'),
  CONSTRAINT `coordination_tasks_ck_16` CHECK (`state` in ('queued','running','succeeded','failed','cancelled','skipped')),
  CONSTRAINT `coordination_tasks_ck_17` CHECK (`task_class_id` regexp '^[a-z][a-z0-9.-]{0,63}$'),
  CONSTRAINT `coordination_tasks_ck_18` CHECK (`task_kind` in ('operation','join'))
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "coordination_dependencies" table
CREATE TABLE `coordination_dependencies` (
  `workflow_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `task_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `depends_on` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  PRIMARY KEY (`workflow_id`, `task_id`, `depends_on`),
  INDEX `dependencies_parent_idx` (`workflow_id`, `depends_on`, `task_id`),
  CONSTRAINT `coordination_dependencies_ibfk_1` FOREIGN KEY (`workflow_id`, `task_id`) REFERENCES `coordination_tasks` (`workflow_id`, `task_id`) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT `coordination_dependencies_ibfk_2` FOREIGN KEY (`workflow_id`, `depends_on`) REFERENCES `coordination_tasks` (`workflow_id`, `task_id`) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT `coordination_dependencies_ck_01` CHECK (`task_id` <> `depends_on`)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "file_index_sets" table
CREATE TABLE `file_index_sets` (
  `id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `namespace` varchar(255) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `name` varchar(200) NOT NULL,
  `management_group` varchar(64) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `revision` bigint NOT NULL DEFAULT 1,
  `created_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  `updated_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`id`),
  INDEX `management_group` (`management_group`),
  UNIQUE INDEX `namespace` (`namespace`, `name`),
  CONSTRAINT `file_index_sets_ibfk_1` FOREIGN KEY (`management_group`) REFERENCES `access_groups` (`group_key`) ON UPDATE RESTRICT ON DELETE RESTRICT,
  CONSTRAINT `file_index_sets_ck_01` CHECK (`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `file_index_sets_ck_02` CHECK (octet_length(`name`) between 1 and 200 and trim(`name`) = `name`),
  CONSTRAINT `file_index_sets_ck_03` CHECK (`namespace` regexp '^[a-z][a-z0-9-]{0,63}$'),
  CONSTRAINT `file_index_sets_ck_04` CHECK (`revision` > 0)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "files_objects" table
CREATE TABLE `files_objects` (
  `id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `object_key` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `metadata` longtext NOT NULL,
  `content_type` varchar(255) NOT NULL,
  `size_bytes` bigint NOT NULL,
  `sha256` varbinary(32) NULL,
  `revision` bigint NOT NULL DEFAULT 1,
  `state` varchar(32) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `updated_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`id`),
  INDEX `objects_pending_idx` (`updated_at`, `id`),
  INDEX `objects_ready_cursor_idx` (`id`),
  UNIQUE INDEX `object_key` (`object_key`),
  CONSTRAINT `files_objects_ck_01` CHECK (`state` <> 'ready' or `sha256` is not null),
  CONSTRAINT `files_objects_ck_02` CHECK (`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `files_objects_ck_03` CHECK (`object_key` is null or `object_key` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `files_objects_ck_04` CHECK (octet_length(`content_type`) between 3 and 255),
  CONSTRAINT `files_objects_ck_05` CHECK (json_type(`metadata`) = 'OBJECT'),
  CONSTRAINT `files_objects_ck_06` CHECK (`revision` > 0),
  CONSTRAINT `files_objects_ck_07` CHECK (`sha256` is null or octet_length(`sha256`) = 32),
  CONSTRAINT `files_objects_ck_08` CHECK (`size_bytes` >= 0),
  CONSTRAINT `files_objects_ck_09` CHECK (`state` in ('pending','ready','deleting','failed'))
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "file_index_members" table
CREATE TABLE `file_index_members` (
  `set_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `object_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  PRIMARY KEY (`set_id`, `object_id`),
  INDEX `members_object_lookup_idx` (`object_id`, `set_id`),
  CONSTRAINT `file_index_members_ibfk_1` FOREIGN KEY (`set_id`) REFERENCES `file_index_sets` (`id`) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT `file_index_members_ibfk_2` FOREIGN KEY (`object_id`) REFERENCES `files_objects` (`id`) ON UPDATE RESTRICT ON DELETE CASCADE
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "files_memberships" table
CREATE TABLE `files_memberships` (
  `object_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `group_key` varchar(64) CHARSET ascii NOT NULL COLLATE ascii_bin,
  PRIMARY KEY (`object_id`, `group_key`),
  INDEX `memberships_group_cursor_idx` (`group_key`, `object_id`),
  CONSTRAINT `files_memberships_ibfk_1` FOREIGN KEY (`object_id`) REFERENCES `files_objects` (`id`) ON UPDATE RESTRICT ON DELETE CASCADE,
  CONSTRAINT `files_memberships_ibfk_2` FOREIGN KEY (`group_key`) REFERENCES `access_groups` (`group_key`) ON UPDATE RESTRICT ON DELETE RESTRICT
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "uploads_requests" table
CREATE TABLE `uploads_requests` (
  `user_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `request_key` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `request_hash` varbinary(32) NOT NULL,
  `object_id` char(36) CHARSET ascii NULL COLLATE ascii_bin,
  `state` varchar(32) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `updated_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`user_id`, `request_key`),
  INDEX `object_id` (`object_id`),
  INDEX `requests_cleanup_idx` (`state`, `updated_at`),
  CONSTRAINT `uploads_requests_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `access_users` (`id`) ON UPDATE RESTRICT ON DELETE RESTRICT,
  CONSTRAINT `uploads_requests_ibfk_2` FOREIGN KEY (`object_id`) REFERENCES `files_objects` (`id`) ON UPDATE RESTRICT ON DELETE SET NULL,
  CONSTRAINT `uploads_requests_ck_01` CHECK (`request_key` is null or `request_key` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `uploads_requests_ck_02` CHECK (octet_length(`request_hash`) = 32),
  CONSTRAINT `uploads_requests_ck_03` CHECK (`state` in ('pending','ready','failed','deleted'))
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
-- Create "uploads_staged" table
CREATE TABLE `uploads_staged` (
  `id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `object_key` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `user_id` char(36) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `group_keys` longtext NOT NULL,
  `size_bytes` bigint NOT NULL,
  `sha256` varbinary(32) NOT NULL,
  `state` varchar(32) CHARSET ascii NOT NULL COLLATE ascii_bin,
  `updated_at` datetime(6) NOT NULL DEFAULT (current_timestamp(6)),
  PRIMARY KEY (`id`),
  UNIQUE INDEX `object_key` (`object_key`),
  INDEX `staged_cleanup_idx` (`state`, `updated_at`),
  INDEX `user_id` (`user_id`),
  CONSTRAINT `uploads_staged_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `access_users` (`id`) ON UPDATE RESTRICT ON DELETE RESTRICT,
  CONSTRAINT `uploads_staged_ck_01` CHECK (`group_keys` is null or json_type(`group_keys`) = 'ARRAY'),
  CONSTRAINT `uploads_staged_ck_02` CHECK (`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `uploads_staged_ck_03` CHECK (`object_key` is null or `object_key` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
  CONSTRAINT `uploads_staged_ck_04` CHECK (json_length(`group_keys`) > 0),
  CONSTRAINT `uploads_staged_ck_05` CHECK (octet_length(`sha256`) = 32),
  CONSTRAINT `uploads_staged_ck_06` CHECK (`size_bytes` >= 0),
  CONSTRAINT `uploads_staged_ck_07` CHECK (`state` in ('pending','ready','deleting','failed'))
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

-- Initialize the global revision counter.
INSERT INTO data_revision_seq(singleton, value) VALUES (1, 0);

-- Record the verified physical schema after Atlas completes. Runtime has read
-- access only, so unexpected DDL cannot update its own baseline.
CREATE TABLE `core_schema_state` (
  `singleton` int NOT NULL,
  `format_id` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `fingerprint` char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (`singleton`),
  CONSTRAINT `core_schema_state_singleton` CHECK (`singleton` = 1)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE `coordination_transfer_state` (
  `singleton` bool NOT NULL,
  PRIMARY KEY (`singleton`),
  CONSTRAINT `transfer_state_singleton` CHECK (`singleton` = 1)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE coordination_placements (
  engine_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  namespace varchar(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  generation bigint NOT NULL,
  manifest longtext NOT NULL,
  PRIMARY KEY (engine_id, namespace)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE coordination_partition_streams (
  migration_id varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  descriptor longtext NOT NULL,
  last_sequence bigint NOT NULL,
  applied_sequence bigint NOT NULL,
  copy_cursor longtext NOT NULL,
  copy_complete bigint NOT NULL,
  PRIMARY KEY (migration_id)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE coordination_partition_journal (
  migration_id varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  sequence bigint NOT NULL,
  change_data longtext NOT NULL,
  PRIMARY KEY (migration_id, sequence)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE coordination_partition_fences (
  engine_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  namespace varchar(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  partition_id bigint NOT NULL,
  generation bigint NOT NULL,
  state varchar(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  migration_id varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (engine_id, namespace, partition_id)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE coordination_partition_migrations (
  migration_id varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  descriptor longtext NOT NULL,
  phase varchar(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (migration_id)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;

CREATE TABLE coordination_partition_claims (
  engine_id varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  namespace varchar(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  partition_id bigint NOT NULL,
  migration_id varchar(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (engine_id, namespace, partition_id)
) ENGINE=InnoDB CHARSET utf8mb4 COLLATE utf8mb4_bin;
