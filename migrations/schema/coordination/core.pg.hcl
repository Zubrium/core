table "dependencies" {
  schema = schema.coordination
  column "workflow_id" {
    null = false
    type = uuid
  }
  column "task_id" {
    null = false
    type = uuid
  }
  column "depends_on" {
    null = false
    type = uuid
  }
  primary_key {
    columns = [column.workflow_id, column.task_id, column.depends_on]
  }
  foreign_key "dependencies_workflow_id_depends_on_fkey" {
    columns     = [column.workflow_id, column.depends_on]
    ref_columns = [table.tasks.column.workflow_id, table.tasks.column.task_id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  foreign_key "dependencies_workflow_id_task_id_fkey" {
    columns     = [column.workflow_id, column.task_id]
    ref_columns = [table.tasks.column.workflow_id, table.tasks.column.task_id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "dependencies_parent_idx" {
    columns = [column.workflow_id, column.depends_on, column.task_id]
  }
  check "dependencies_check" {
    expr = "(task_id <> depends_on)"
  }
}

table "instances" {
  schema = schema.coordination
  column "instance_id" {
    null = false
    type = uuid
  }
  column "config_epoch" {
    null = false
    type = bigint
  }
  column "lease_until" {
    null = false
    type = timestamptz
  }
  primary_key {
    columns = [column.instance_id]
  }
  index "instances_lease_idx" {
    columns = [column.lease_until]
  }
  check "instances_config_epoch_check" {
    expr = "(config_epoch > 0)"
  }
}

table "runtime" {
  schema = schema.coordination
  column "singleton" {
    null    = false
    type    = boolean
    default = true
  }
  column "fingerprint" {
    null = false
    type = text
  }
  column "epoch" {
    null = false
    type = bigint
  }
  primary_key {
    columns = [column.singleton]
  }
  check "runtime_epoch_check" {
    expr = "(epoch > 0)"
  }
  check "runtime_fingerprint_check" {
    expr = "(fingerprint ~ '^[a-f0-9]{64}$'::text)"
  }
  check "runtime_singleton_check" {
    expr = "singleton"
  }
}

table "tasks" {
  schema = schema.coordination
  column "task_id" {
    null = false
    type = uuid
  }
  column "workflow_id" {
    null = false
    type = uuid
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
    type = uuid
  }
  column "emission_key" {
    null = true
    type = text
  }
  column "payload" {
    null = false
    type = jsonb
  }
  column "result" {
    null = true
    type = jsonb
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
    type    = timestamptz
    default = sql("clock_timestamp()")
  }
  column "lease_owner" {
    null = true
    type = uuid
  }
  column "lease_until" {
    null = true
    type = timestamptz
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
    null = true
    type = text
  }
  column "created_at" {
    null    = false
    type    = timestamptz
    default = sql("clock_timestamp()")
  }
  column "updated_at" {
    null    = false
    type    = timestamptz
    default = sql("clock_timestamp()")
  }
  primary_key {
    columns = [column.task_id]
  }
  foreign_key "tasks_workflow_id_fkey" {
    columns     = [column.workflow_id]
    ref_columns = [table.workflows.column.workflow_id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  foreign_key "tasks_workflow_id_parent_task_id_fkey" {
    columns     = [column.workflow_id, column.parent_task_id]
    ref_columns = [table.tasks.column.workflow_id, table.tasks.column.task_id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "tasks_claim_idx" {
    columns = [column.state, column.available_at, column.created_at]
    where   = "((state = 'queued'::text) AND (task_kind = 'operation'::text))"
  }
  index "tasks_emission_idempotency_idx" {
    unique  = true
    columns = [column.workflow_id, column.parent_task_id, column.emission_key]
    where   = "(parent_task_id IS NOT NULL)"
  }
  index "tasks_lease_idx" {
    columns = [column.lease_until]
    where   = "(state = 'running'::text)"
  }
  index "tasks_workflow_idx" {
    columns = [column.workflow_id, column.created_at, column.task_id]
  }
  check "tasks_attempts_check" {
    expr = "(attempts >= 0)"
  }
  check "tasks_check" {
    expr = "(((task_kind = 'operation'::text) AND (task_class_id IS NOT NULL) AND (operation_id IS NOT NULL) AND (contract_version IS NOT NULL)) OR ((task_kind = 'join'::text) AND (task_class_id IS NULL) AND (operation_id IS NULL) AND (contract_version IS NULL)))"
  }
  check "tasks_check1" {
    expr = "(((parent_task_id IS NULL) AND (emission_key IS NULL)) OR ((parent_task_id IS NOT NULL) AND (emission_key IS NOT NULL)))"
  }
  check "tasks_check2" {
    expr = "(((state = 'running'::text) AND (lease_owner IS NOT NULL) AND (lease_until IS NOT NULL)) OR ((state <> 'running'::text) AND (lease_owner IS NULL) AND (lease_until IS NULL)))"
  }
  check "tasks_config_epoch_check" {
    expr = "(config_epoch > 0)"
  }
  check "tasks_contract_version_check" {
    expr = "(contract_version > 0)"
  }
  check "tasks_emission_key_check" {
    expr = "((emission_key IS NULL) OR ((length(emission_key) >= 1) AND (length(emission_key) <= 256)))"
  }
  check "tasks_error_code_check" {
    expr = "((error_code IS NULL) OR (error_code ~ '^[a-z][a-z0-9._-]{0,127}$'::text))"
  }
  check "tasks_fencing_token_check" {
    expr = "(fencing_token >= 0)"
  }
  check "tasks_max_attempts_check" {
    expr = "((max_attempts >= 1) AND (max_attempts <= 100))"
  }
  check "tasks_operation_id_check" {
    expr = "(operation_id ~ '^[a-z][a-z0-9._/-]{0,127}$'::text)"
  }
  check "tasks_payload_check" {
    expr = "(jsonb_typeof(payload) = 'object'::text)"
  }
  check "tasks_result_check" {
    expr = "((result IS NULL) OR (jsonb_typeof(result) = 'object'::text))"
  }
  check "tasks_state_check" {
    expr = "(state = ANY (ARRAY['queued'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'cancelled'::text, 'skipped'::text]))"
  }
  check "tasks_task_class_id_check" {
    expr = "(task_class_id ~ '^[a-z][a-z0-9.-]{0,63}$'::text)"
  }
  check "tasks_task_kind_check" {
    expr = "(task_kind = ANY (ARRAY['operation'::text, 'join'::text]))"
  }
  unique "tasks_workflow_id_task_id_key" {
    columns = [column.workflow_id, column.task_id]
  }
}

table "workflows" {
  schema = schema.coordination
  column "workflow_id" {
    null = false
    type = uuid
  }
  column "root_task_id" {
    null = false
    type = uuid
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
    type = bytea
  }
  column "config_epoch" {
    null = false
    type = bigint
  }
  column "state" {
    null = false
    type = text
  }
  column "result" {
    null = true
    type = jsonb
  }
  column "created_at" {
    null    = false
    type    = timestamptz
    default = sql("clock_timestamp()")
  }
  column "updated_at" {
    null    = false
    type    = timestamptz
    default = sql("clock_timestamp()")
  }
  column "expires_at" {
    null = true
    type = timestamptz
  }
  primary_key {
    columns = [column.workflow_id]
  }
  index "workflows_expiry_idx" {
    columns = [column.expires_at]
    where   = "(expires_at IS NOT NULL)"
  }
  index "workflows_state_idx" {
    columns = [column.state, column.updated_at]
  }
  check "workflows_config_epoch_check" {
    expr = "(config_epoch > 0)"
  }
  check "workflows_idempotency_key_check" {
    expr = "((length(idempotency_key) >= 1) AND (length(idempotency_key) <= 256))"
  }
  check "workflows_input_hash_check" {
    expr = "(octet_length(input_hash) = 32)"
  }
  check "workflows_owner_class_id_check" {
    expr = "(owner_class_id ~ '^[a-z][a-z0-9.-]{0,63}$'::text)"
  }
  check "workflows_result_check" {
    expr = "((result IS NULL) OR (jsonb_typeof(result) = 'object'::text))"
  }
  check "workflows_state_check" {
    expr = "(state = ANY (ARRAY['queued'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'cancelled'::text]))"
  }
  unique "workflows_owner_class_id_idempotency_key_key" {
    columns = [column.owner_class_id, column.idempotency_key]
  }
}

schema "coordination" {
}
