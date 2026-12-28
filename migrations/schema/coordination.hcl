table "dependencies" {
  column "workflow_id" {
    null = "false"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  column "task_id" {
    null = "false"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  column "depends_on" {
    null = "false"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  postgres {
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
  sqlite {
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
  mariadb {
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
}
table "instances" {
  column "instance_id" {
    postgres {
      null = "false"
      type = "uuid"
    }
    sqlite {
      null = "true"
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      null    = "false"
      type    = "char(36)"
    }
  }
  column "config_epoch" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "lease_until" {
    null = "false"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "executor_classes" {
    null = "false"
    postgres {
      type = "text"
      default = "\"\""
    }
    sqlite {
      type = "text"
      default = "\"\""
    }
    mariadb {
      type = "text"
      default = "\"\""
    }
  }
  postgres {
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
  sqlite {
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
  mariadb {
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
}
table "runtime" {
  column "singleton" {
    postgres {
      default = "true"
      null    = "false"
      type    = "boolean"
    }
    sqlite {
      default = "1"
      null    = "true"
      type    = "integer"
    }
    mariadb {
      default = "1"
      null    = "false"
      type    = "bool"
    }
  }
  column "fingerprint" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(64)"
    }
  }
  column "epoch" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  postgres {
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
  sqlite {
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
  mariadb {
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
}
table "tasks" {
  column "is_cleanup" {
    null = "false"
    postgres {
      type = "boolean"
      default = "false"
    }
    sqlite {
      type = "integer"
      default = "0"
    }
    mariadb {
      type = "boolean"
      default = "0"
    }
  }
  column "task_id" {
    postgres {
      null = "false"
      type = "uuid"
    }
    sqlite {
      null = "true"
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      null    = "false"
      type    = "char(36)"
    }
  }
  column "workflow_id" {
    null = "false"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  column "task_kind" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(32)"
    }
  }
  column "task_class_id" {
    null = "true"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(64)"
    }
  }
  column "operation_id" {
    null = "true"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(128)"
    }
  }
  column "contract_version" {
    null = "true"
    postgres {
      type = "integer"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "int"
    }
  }
  column "parent_task_id" {
    null = "true"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  column "emission_key" {
    null = "true"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "varchar(256)"
    }
  }
  column "payload" {
    null = "false"
    postgres {
      type = "jsonb"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "result" {
    null = "true"
    postgres {
      type = "jsonb"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "state" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(32)"
    }
  }
  column "attempts" {
    default = "0"
    null    = "false"
    postgres {
      type = "integer"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "int"
    }
  }
  column "max_attempts" {
    null = "false"
    postgres {
      type = "integer"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "int"
    }
  }
  column "available_at" {
    null = "false"
    postgres {
      default = "sql(\"clock_timestamp()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  column "lease_owner" {
    null = "true"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  column "lease_until" {
    null = "true"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "fencing_token" {
    default = "0"
    null    = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "config_epoch" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "error_code" {
    null = "true"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(128)"
    }
  }
  column "created_at" {
    null = "false"
    postgres {
      default = "sql(\"clock_timestamp()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  column "updated_at" {
    null = "false"
    postgres {
      default = "sql(\"clock_timestamp()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  postgres {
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
  sqlite {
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
  mariadb {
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
}
table "workflows" {
  column "freshness_key" {
    null = "true"
    postgres { type = "varchar(64)" }
    sqlite { type = "text" }
    mariadb { type = "varchar(64)" }
  }
  column "freshness_version" {
    null = "false"
    postgres {
      type = "bigint"
      default = "0"
    }
    sqlite {
      type = "integer"
      default = "0"
    }
    mariadb {
      type = "bigint"
      default = "0"
    }
  }
  column "pending_until" {
    null = "true"
    postgres { type = "timestamptz" }
    sqlite { type = "text" }
    mariadb { type = "datetime(6)" }
  }
  column "termination_reason" {
    null = "true"
    postgres { type = "varchar(32)" }
    sqlite { type = "text" }
    mariadb { type = "varchar(32)" }
  }
  column "cancel_requested" {
    null = "false"
    postgres {
      type = "boolean"
      default = "false"
    }
    sqlite {
      type = "integer"
      default = "0"
    }
    mariadb {
      type = "boolean"
      default = "0"
    }
  }
  column "workflow_id" {
    postgres {
      null = "false"
      type = "uuid"
    }
    sqlite {
      null = "true"
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      null    = "false"
      type    = "char(36)"
    }
  }
  column "root_task_id" {
    null = "false"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  column "owner_class_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(64)"
    }
  }
  column "idempotency_key" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "varchar(256)"
    }
  }
  column "input_hash" {
    null = "false"
    postgres {
      type = "bytea"
    }
    sqlite {
      type = "blob"
    }
    mariadb {
      type = "varbinary(32)"
    }
  }
  column "config_epoch" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "state" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(32)"
    }
  }
  column "result" {
    null = "true"
    postgres {
      type = "jsonb"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "created_at" {
    null = "false"
    postgres {
      default = "sql(\"clock_timestamp()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  column "updated_at" {
    null = "false"
    postgres {
      default = "sql(\"clock_timestamp()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  column "expires_at" {
    null = "true"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  postgres {
    primary_key {
      columns = [column.workflow_id]
    }
    index "workflows_expiry_idx" {
      columns = [column.expires_at]
      where   = "(expires_at IS NOT NULL)"
    }
    index "workflows_pending_idx" {
      columns = [column.owner_class_id, column.state, column.pending_until]
    }
    index "workflows_freshness_idx" {
      columns = [column.owner_class_id, column.freshness_key, column.freshness_version]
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
  sqlite {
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
    index "workflows_pending_idx" {
      columns = [column.owner_class_id, column.state, column.pending_until]
    }
    index "workflows_freshness_idx" {
      columns = [column.owner_class_id, column.freshness_key, column.freshness_version]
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
  mariadb {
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
    index "workflows_pending_idx" {
      columns = [column.owner_class_id, column.state, column.pending_until]
    }
    index "workflows_freshness_idx" {
      columns = [column.owner_class_id, column.freshness_key, column.freshness_version]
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
}

table "transfer_state" {
  column "singleton" {
    postgres { type = "boolean" }
    sqlite { type = "integer" }
    mariadb {
      type = "bool"
    }
    null = "false"
  }
  postgres {
    primary_key { columns = [column.singleton] }
    check "transfer_state_singleton" { expr = "singleton" }
  }
  sqlite {
    primary_key { columns = [column.singleton] }
    check "transfer_state_singleton" { expr = "singleton = 1" }
  }
  mariadb {
    primary_key { columns = [column.singleton] }
    check "transfer_state_singleton" { expr = "singleton = 1" }
  }
}

table "schema_state" {
  column "singleton" {
    postgres { type = "boolean" }
    null = "false"
  }
  column "format_id" {
    postgres { type = "text" }
    null = "false"
  }
  column "fingerprint" {
    postgres { type = "text" }
    null = "false"
  }
  postgres {
    primary_key { columns = [column.singleton] }
    check "schema_state_singleton" { expr = "singleton" }
    check "schema_state_fingerprint" { expr = "fingerprint ~ '^[a-f0-9]{64}$'" }
  }
}

table "placements" {
  column "engine_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "namespace" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(255)"
    }
  }
  column "generation" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "manifest" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  postgres {
    primary_key {
      columns = [column.engine_id, column.namespace]
    }
  }
  sqlite {
    primary_key {
      columns = [column.engine_id, column.namespace]
    }
  }
  mariadb {
    primary_key {
      columns = [column.engine_id, column.namespace]
    }
  }
}

table "partition_streams" {
  column "copy_cursor" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb { type = "longtext" }
  }
  column "copy_complete" {
    null = "false"
    postgres { type = "bigint" }
    sqlite { type = "integer" }
    mariadb { type = "bigint" }
  }
  column "migration_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(128)"
    }
  }
  column "descriptor" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "last_sequence" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "applied_sequence" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  postgres {
    primary_key { columns = [column.migration_id] }
  }
  sqlite {
    primary_key { columns = [column.migration_id] }
  }
  mariadb {
    primary_key { columns = [column.migration_id] }
  }
}

table "partition_journal" {
  column "migration_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(128)"
    }
  }
  column "sequence" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "change_data" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  postgres {
    primary_key { columns = [column.migration_id, column.sequence] }
  }
  sqlite {
    primary_key { columns = [column.migration_id, column.sequence] }
  }
  mariadb {
    primary_key { columns = [column.migration_id, column.sequence] }
  }
}

table "partition_fences" {
  column "engine_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "namespace" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(255)"
    }
  }
  column "partition_id" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "generation" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "state" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(16)"
    }
  }
  column "migration_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(128)"
    }
  }
  postgres {
    primary_key { columns = [column.engine_id, column.namespace, column.partition_id] }
  }
  sqlite {
    primary_key { columns = [column.engine_id, column.namespace, column.partition_id] }
  }
  mariadb {
    primary_key { columns = [column.engine_id, column.namespace, column.partition_id] }
  }
}

table "partition_migrations" {
  column "migration_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(128)"
    }
  }
  column "descriptor" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "phase" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(16)"
    }
  }
  postgres {
    primary_key { columns = [column.migration_id] }
  }
  sqlite {
    primary_key { columns = [column.migration_id] }
  }
  mariadb {
    primary_key { columns = [column.migration_id] }
  }
}

table "partition_claims" {
  column "engine_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "namespace" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(255)"
    }
  }
  column "partition_id" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "migration_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(128)"
    }
  }
  postgres {
    primary_key { columns = [column.engine_id, column.namespace, column.partition_id] }
  }
  sqlite {
    primary_key { columns = [column.engine_id, column.namespace, column.partition_id] }
  }
  mariadb {
    primary_key { columns = [column.engine_id, column.namespace, column.partition_id] }
  }
}

table "admission_locks" {
  column "class_id" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  postgres {
    primary_key { columns = [column.class_id] }
  }
  sqlite {
    primary_key { columns = [column.class_id] }
  }
  mariadb {
    primary_key { columns = [column.class_id] }
  }
}

table "shards" {
  column "shard_id" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "identity" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "char(64)"
    }
  }
  column "state" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(16)"
    }
  }
  postgres {
    primary_key { columns = [column.shard_id] }
    check "shards_state" { expr = "state IN ('active','draining','detached')" }
  }
  sqlite {
    primary_key { columns = [column.shard_id] }
    check "shards_state" { expr = "state IN ('active','draining','detached')" }
  }
  mariadb {
    primary_key { columns = [column.shard_id] }
    check "shards_state" { expr = "state IN ('active','draining','detached')" }
  }
}

table "shard_audit" {
  column "event_id" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "char(32)"
    }
  }
  column "shard_id" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "actor_id" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "action" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(16)"
    }
  }
  column "at_us" {
    null = "false"
    postgres { type = "bigint" }
    sqlite { type = "integer" }
    mariadb { type = "bigint" }
  }
  postgres {
    primary_key { columns = [column.event_id] }
  }
  sqlite {
    primary_key { columns = [column.event_id] }
  }
  mariadb {
    primary_key { columns = [column.event_id] }
  }
}

table "shard_identity" {
  column "singleton" {
    null = "false"
    postgres { type = "boolean" }
    sqlite { type = "integer" }
    mariadb { type = "boolean" }
  }
  column "shard_id" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "identity" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "char(64)"
    }
  }
  postgres {
    primary_key { columns = [column.singleton] }
    check "shard_identity_singleton" { expr = "singleton" }
  }
  sqlite {
    primary_key { columns = [column.singleton] }
    check "shard_identity_singleton" { expr = "singleton=1" }
  }
  mariadb {
    primary_key { columns = [column.singleton] }
    check "shard_identity_singleton" { expr = "singleton=1" }
  }
}
