table "coordination_dependencies" {
  schema = schema.core
  column "workflow_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "task_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "depends_on" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  primary_key {
    columns = [column.workflow_id, column.task_id, column.depends_on]
  }
  foreign_key "coordination_dependencies_ibfk_1" {
    columns     = [column.workflow_id, column.task_id]
    ref_columns = [table.coordination_tasks.column.workflow_id, table.coordination_tasks.column.task_id]
    on_update   = RESTRICT
    on_delete   = CASCADE
  }
  foreign_key "coordination_dependencies_ibfk_2" {
    columns     = [column.workflow_id, column.depends_on]
    ref_columns = [table.coordination_tasks.column.workflow_id, table.coordination_tasks.column.task_id]
    on_update   = RESTRICT
    on_delete   = CASCADE
  }
  index "dependencies_parent_idx" {
    columns = [column.workflow_id, column.depends_on, column.task_id]
  }
  check "coordination_dependencies_ck_01" {
    expr = "`task_id` <> `depends_on`"
  }
}

table "coordination_instances" {
  schema = schema.core
  column "instance_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "config_epoch" {
    null = false
    type = bigint
  }
  column "lease_until" {
    null = false
    type = datetime(6)
  }
  primary_key {
    columns = [column.instance_id]
  }
  index "instances_lease_idx" {
    columns = [column.lease_until]
  }
  check "coordination_instances_ck_01" {
    expr = "`config_epoch` > 0"
  }
  check "coordination_instances_ck_02" {
    expr = "`instance_id` is null or `instance_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
}

table "coordination_runtime" {
  schema = schema.core
  column "singleton" {
    null    = false
    type    = bool
    default = 1
  }
  column "fingerprint" {
    null    = false
    type    = varchar(64)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "epoch" {
    null = false
    type = bigint
  }
  primary_key {
    columns = [column.singleton]
  }
  check "coordination_runtime_ck_01" {
    expr = "`singleton` in (0,1)"
  }
  check "coordination_runtime_ck_02" {
    expr = "`epoch` > 0"
  }
  check "coordination_runtime_ck_03" {
    expr = "`fingerprint` regexp '^[a-f0-9]{64}$'"
  }
  check "coordination_runtime_ck_04" {
    expr = "`singleton`"
  }
}

table "coordination_tasks" {
  schema = schema.core
  column "task_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "workflow_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "task_kind" {
    null    = false
    type    = varchar(32)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "task_class_id" {
    null    = true
    type    = varchar(64)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "operation_id" {
    null    = true
    type    = varchar(128)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "contract_version" {
    null = true
    type = int
  }
  column "parent_task_id" {
    null    = true
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "emission_key" {
    null = true
    type = varchar(256)
  }
  column "payload" {
    null = false
    type = longtext
  }
  column "result" {
    null = true
    type = longtext
  }
  column "state" {
    null    = false
    type    = varchar(32)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "attempts" {
    null    = false
    type    = int
    default = 0
  }
  column "max_attempts" {
    null = false
    type = int
  }
  column "available_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  column "lease_owner" {
    null    = true
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "lease_until" {
    null = true
    type = datetime(6)
  }
  column "fencing_token" {
    null    = false
    type    = bigint
    default = 0
  }
  column "config_epoch" {
    null = false
    type = bigint
  }
  column "error_code" {
    null    = true
    type    = varchar(128)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "created_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  column "updated_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  primary_key {
    columns = [column.task_id]
  }
  foreign_key "coordination_tasks_ibfk_1" {
    columns     = [column.workflow_id]
    ref_columns = [table.coordination_workflows.column.workflow_id]
    on_update   = RESTRICT
    on_delete   = CASCADE
  }
  foreign_key "coordination_tasks_ibfk_2" {
    columns     = [column.workflow_id, column.parent_task_id]
    ref_columns = [table.coordination_tasks.column.workflow_id, table.coordination_tasks.column.task_id]
    on_update   = RESTRICT
    on_delete   = RESTRICT
  }
  index "tasks_claim_idx" {
    columns = [column.state, column.available_at, column.created_at]
  }
  index "tasks_emission_idempotency_idx" {
    unique  = true
    columns = [column.workflow_id, column.parent_task_id, column.emission_key]
  }
  index "tasks_lease_idx" {
    columns = [column.lease_until]
  }
  index "tasks_workflow_idx" {
    columns = [column.workflow_id, column.created_at, column.task_id]
  }
  index "workflow_id" {
    unique  = true
    columns = [column.workflow_id, column.task_id]
  }
  check "coordination_tasks_ck_01" {
    expr = "`attempts` >= 0"
  }
  check "coordination_tasks_ck_02" {
    expr = "`config_epoch` > 0"
  }
  check "coordination_tasks_ck_03" {
    expr = "`task_kind` = 'operation' and `task_class_id` is not null and `operation_id` is not null and `contract_version` is not null or `task_kind` = 'join' and `task_class_id` is null and `operation_id` is null and `contract_version` is null"
  }
  check "coordination_tasks_ck_04" {
    expr = "`parent_task_id` is null and `emission_key` is null or `parent_task_id` is not null and `emission_key` is not null"
  }
  check "coordination_tasks_ck_05" {
    expr = "`state` = 'running' and `lease_owner` is not null and `lease_until` is not null or `state` <> 'running' and `lease_owner` is null and `lease_until` is null"
  }
  check "coordination_tasks_ck_06" {
    expr = "`task_id` is null or `task_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "coordination_tasks_ck_07" {
    expr = "`lease_owner` is null or `lease_owner` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "coordination_tasks_ck_08" {
    expr = "`contract_version` > 0"
  }
  check "coordination_tasks_ck_09" {
    expr = "`emission_key` is null or octet_length(`emission_key`) between 1 and 256"
  }
  check "coordination_tasks_ck_10" {
    expr = "`error_code` is null or `error_code` regexp '^[a-z][a-z0-9._-]{0,127}$'"
  }
  check "coordination_tasks_ck_11" {
    expr = "`fencing_token` >= 0"
  }
  check "coordination_tasks_ck_12" {
    expr = "`max_attempts` between 1 and 100"
  }
  check "coordination_tasks_ck_13" {
    expr = "`operation_id` regexp '^[a-z][a-z0-9._/-]{0,127}$'"
  }
  check "coordination_tasks_ck_14" {
    expr = "json_type(`payload`) = 'OBJECT'"
  }
  check "coordination_tasks_ck_15" {
    expr = "`result` is null or json_type(`result`) = 'OBJECT'"
  }
  check "coordination_tasks_ck_16" {
    expr = "`state` in ('queued','running','succeeded','failed','cancelled','skipped')"
  }
  check "coordination_tasks_ck_17" {
    expr = "`task_class_id` regexp '^[a-z][a-z0-9.-]{0,63}$'"
  }
  check "coordination_tasks_ck_18" {
    expr = "`task_kind` in ('operation','join')"
  }
}

table "coordination_workflows" {
  schema = schema.core
  column "workflow_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "root_task_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "owner_class_id" {
    null    = false
    type    = varchar(64)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "idempotency_key" {
    null = false
    type = varchar(256)
  }
  column "input_hash" {
    null = false
    type = varbinary(32)
  }
  column "config_epoch" {
    null = false
    type = bigint
  }
  column "state" {
    null    = false
    type    = varchar(32)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "result" {
    null = true
    type = longtext
  }
  column "created_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  column "updated_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  column "expires_at" {
    null = true
    type = datetime(6)
  }
  primary_key {
    columns = [column.workflow_id]
  }
  index "owner_class_id" {
    unique  = true
    columns = [column.owner_class_id, column.idempotency_key]
  }
  index "workflows_expiry_idx" {
    columns = [column.expires_at]
  }
  index "workflows_state_idx" {
    columns = [column.state, column.updated_at]
  }
  check "coordination_workflows_ck_01" {
    expr = "`config_epoch` > 0"
  }
  check "coordination_workflows_ck_02" {
    expr = "`workflow_id` is null or `workflow_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "coordination_workflows_ck_03" {
    expr = "`root_task_id` is null or `root_task_id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "coordination_workflows_ck_04" {
    expr = "octet_length(`idempotency_key`) between 1 and 256"
  }
  check "coordination_workflows_ck_05" {
    expr = "octet_length(`input_hash`) = 32"
  }
  check "coordination_workflows_ck_06" {
    expr = "`owner_class_id` regexp '^[a-z][a-z0-9.-]{0,63}$'"
  }
  check "coordination_workflows_ck_07" {
    expr = "`result` is null or json_type(`result`) = 'OBJECT'"
  }
  check "coordination_workflows_ck_08" {
    expr = "`state` in ('queued','running','succeeded','failed','cancelled')"
  }
}
