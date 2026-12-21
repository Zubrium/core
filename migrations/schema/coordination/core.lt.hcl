table "coordination_runtime" {
  schema = schema.main
  column "singleton" {
    null    = true
    type    = integer
    default = 1
  }
  column "fingerprint" {
    null = false
    type = text
  }
  column "epoch" {
    null = false
    type = integer
  }
  primary_key {
    columns = [column.singleton]
  }
  check {
    expr = "(singleton=1)"
  }
  check {
    expr = "(length(fingerprint)=64 AND fingerprint NOT GLOB '*[^a-f0-9]*')"
  }
  check {
    expr = "(epoch>0)"
  }
}

table "coordination_instances" {
  schema = schema.main
  column "instance_id" {
    null = true
    type = text
  }
  column "config_epoch" {
    null = false
    type = integer
  }
  column "lease_until" {
    null = false
    type = text
  }
  primary_key {
    columns = [column.instance_id]
  }
  index "instances_lease_idx" {
    columns = [column.lease_until]
  }
  check {
    expr = "(length(instance_id)=36 AND length(replace(instance_id,'-',''))=32 AND substr(instance_id,9,1)='-' AND substr(instance_id,14,1)='-' AND substr(instance_id,19,1)='-' AND substr(instance_id,24,1)='-' AND instance_id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(config_epoch>0)"
  }
}

table "coordination_workflows" {
  schema = schema.main
  column "workflow_id" {
    null = true
    type = text
  }
  column "root_task_id" {
    null = false
    type = text
  }
  column "owner_class_id" {
    null = false
    type = text
  }
  column "idempotency_key" {
    null = false
    type = text
  }
  column "input_hash" {
    null = false
    type = blob
  }
  column "config_epoch" {
    null = false
    type = integer
  }
  column "state" {
    null = false
    type = text
  }
  column "result" {
    null = true
    type = text
  }
  column "created_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  column "updated_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  column "expires_at" {
    null = true
    type = text
  }
  primary_key {
    columns = [column.workflow_id]
  }
  index "sqlite_autoindex_coordination_workflows_2" {
    unique  = true
    columns = [column.owner_class_id, column.idempotency_key]
  }
  index "workflows_expiry_idx" {
    columns = [column.expires_at]
    where   = "expires_at IS NOT NULL"
  }
  index "workflows_state_idx" {
    columns = [column.state, column.updated_at]
  }
  check {
    expr = "(length(workflow_id)=36 AND length(replace(workflow_id,'-',''))=32 AND substr(workflow_id,9,1)='-' AND substr(workflow_id,14,1)='-' AND substr(workflow_id,19,1)='-' AND substr(workflow_id,24,1)='-' AND workflow_id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(root_task_id)=36 AND length(replace(root_task_id,'-',''))=32 AND substr(root_task_id,9,1)='-' AND substr(root_task_id,14,1)='-' AND substr(root_task_id,19,1)='-' AND substr(root_task_id,24,1)='-' AND root_task_id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(owner_class_id) BETWEEN 1 AND 64 AND substr(owner_class_id,1,1) GLOB '[a-z]' AND owner_class_id NOT GLOB '*[^a-z0-9.-]*')"
  }
  check {
    expr = "(length(idempotency_key) BETWEEN 1 AND 256)"
  }
  check {
    expr = "(length(input_hash)=32)"
  }
  check {
    expr = "(config_epoch>0)"
  }
  check {
    expr = "(state IN ('queued','running','succeeded','failed','cancelled'))"
  }
  check {
    expr = "(result IS NULL OR (json_valid(result) AND json_type(result)='object'))"
  }
}

table "coordination_tasks" {
  schema = schema.main
  column "task_id" {
    null = true
    type = text
  }
  column "workflow_id" {
    null = false
    type = text
  }
  column "task_kind" {
    null = false
    type = text
  }
  column "task_class_id" {
    null = true
    type = text
  }
  column "operation_id" {
    null = true
    type = text
  }
  column "contract_version" {
    null = true
    type = integer
  }
  column "parent_task_id" {
    null = true
    type = text
  }
  column "emission_key" {
    null = true
    type = text
  }
  column "payload" {
    null = false
    type = text
  }
  column "result" {
    null = true
    type = text
  }
  column "state" {
    null = false
    type = text
  }
  column "attempts" {
    null    = false
    type    = integer
    default = 0
  }
  column "max_attempts" {
    null = false
    type = integer
  }
  column "available_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  column "lease_owner" {
    null = true
    type = text
  }
  column "lease_until" {
    null = true
    type = text
  }
  column "fencing_token" {
    null    = false
    type    = integer
    default = 0
  }
  column "config_epoch" {
    null = false
    type = integer
  }
  column "error_code" {
    null = true
    type = text
  }
  column "created_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  column "updated_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  primary_key {
    columns = [column.task_id]
  }
  foreign_key "0" {
    columns     = [column.workflow_id, column.parent_task_id]
    ref_columns = [table.coordination_tasks.column.workflow_id, table.coordination_tasks.column.task_id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  foreign_key "1" {
    columns     = [column.workflow_id]
    ref_columns = [table.coordination_workflows.column.workflow_id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "sqlite_autoindex_coordination_tasks_2" {
    unique  = true
    columns = [column.workflow_id, column.task_id]
  }
  index "tasks_claim_idx" {
    columns = [column.state, column.available_at, column.created_at]
    where   = "state='queued' AND task_kind='operation'"
  }
  index "tasks_emission_idempotency_idx" {
    unique  = true
    columns = [column.workflow_id, column.parent_task_id, column.emission_key]
    where   = "parent_task_id IS NOT NULL"
  }
  index "tasks_lease_idx" {
    columns = [column.lease_until]
    where   = "state='running'"
  }
  index "tasks_workflow_idx" {
    columns = [column.workflow_id, column.created_at, column.task_id]
  }
  check {
    expr = "(length(task_id)=36 AND length(replace(task_id,'-',''))=32 AND substr(task_id,9,1)='-' AND substr(task_id,14,1)='-' AND substr(task_id,19,1)='-' AND substr(task_id,24,1)='-' AND task_id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(task_kind IN ('operation','join'))"
  }
  check {
    expr = "(task_class_id IS NULL OR (length(task_class_id) BETWEEN 1 AND 64 AND substr(task_class_id,1,1) GLOB '[a-z]' AND task_class_id NOT GLOB '*[^a-z0-9.-]*'))"
  }
  check {
    expr = "(operation_id IS NULL OR (length(operation_id) BETWEEN 1 AND 128 AND substr(operation_id,1,1) GLOB '[a-z]' AND operation_id NOT GLOB '*[^a-z0-9._/-]*'))"
  }
  check {
    expr = "(contract_version IS NULL OR contract_version>0)"
  }
  check {
    expr = "(parent_task_id IS NULL OR (length(parent_task_id)=36 AND length(replace(parent_task_id,'-',''))=32 AND substr(parent_task_id,9,1)='-' AND substr(parent_task_id,14,1)='-' AND substr(parent_task_id,19,1)='-' AND substr(parent_task_id,24,1)='-' AND parent_task_id NOT GLOB '*[^0-9a-f-]*'))"
  }
  check {
    expr = "(emission_key IS NULL OR length(emission_key) BETWEEN 1 AND 256)"
  }
  check {
    expr = "(json_valid(payload) AND json_type(payload)='object')"
  }
  check {
    expr = "(result IS NULL OR (json_valid(result) AND json_type(result)='object'))"
  }
  check {
    expr = "(state IN ('queued','running','succeeded','failed','cancelled','skipped'))"
  }
  check {
    expr = "(attempts>=0)"
  }
  check {
    expr = "(max_attempts BETWEEN 1 AND 100)"
  }
  check {
    expr = "(lease_owner IS NULL OR (length(lease_owner)=36 AND length(replace(lease_owner,'-',''))=32 AND substr(lease_owner,9,1)='-' AND substr(lease_owner,14,1)='-' AND substr(lease_owner,19,1)='-' AND substr(lease_owner,24,1)='-' AND lease_owner NOT GLOB '*[^0-9a-f-]*'))"
  }
  check {
    expr = "(fencing_token>=0)"
  }
  check {
    expr = "(config_epoch>0)"
  }
  check {
    expr = "(error_code IS NULL OR (length(error_code) BETWEEN 1 AND 128 AND substr(error_code,1,1) GLOB '[a-z]' AND error_code NOT GLOB '*[^a-z0-9._-]*'))"
  }
  check {
    expr = "((task_kind='operation' AND task_class_id IS NOT NULL AND operation_id IS NOT NULL AND contract_version IS NOT NULL) OR (task_kind='join' AND task_class_id IS NULL AND operation_id IS NULL AND contract_version IS NULL))"
  }
  check {
    expr = "((parent_task_id IS NULL AND emission_key IS NULL) OR (parent_task_id IS NOT NULL AND emission_key IS NOT NULL))"
  }
  check {
    expr = "((state='running' AND lease_owner IS NOT NULL AND lease_until IS NOT NULL) OR (state<>'running' AND lease_owner IS NULL AND lease_until IS NULL))"
  }
}

table "coordination_dependencies" {
  schema = schema.main
  column "workflow_id" {
    null = false
    type = text
  }
  column "task_id" {
    null = false
    type = text
  }
  column "depends_on" {
    null = false
    type = text
  }
  primary_key {
    columns = [column.workflow_id, column.task_id, column.depends_on]
  }
  foreign_key "0" {
    columns     = [column.workflow_id, column.depends_on]
    ref_columns = [table.coordination_tasks.column.workflow_id, table.coordination_tasks.column.task_id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  foreign_key "1" {
    columns     = [column.workflow_id, column.task_id]
    ref_columns = [table.coordination_tasks.column.workflow_id, table.coordination_tasks.column.task_id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "dependencies_parent_idx" {
    columns = [column.workflow_id, column.depends_on, column.task_id]
  }
  check {
    expr = "(task_id<>depends_on)"
  }
}
