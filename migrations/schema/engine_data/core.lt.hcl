table "engine_data_revision_seq" {
  schema = schema.main
  column "singleton" {
    null = true
    type = integer
  }
  column "value" {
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
    expr = "(value>=0)"
  }
}

table "engine_data_records" {
  schema = schema.main
  column "engine_id" {
    null = false
    type = text
  }
  column "namespace" {
    null = false
    type = text
  }
  column "scope_type" {
    null = false
    type = text
  }
  column "scope_id" {
    null = false
    type = text
  }
  column "record_key" {
    null = false
    type = text
  }
  column "payload" {
    null = false
    type = text
  }
  column "payload_version" {
    null = false
    type = integer
  }
  column "index_data" {
    null    = false
    type    = text
    default = "{}"
  }
  column "revision" {
    null = false
    type = integer
  }
  column "expires_at" {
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
    columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.record_key]
  }
  index "records_expiry_idx" {
    columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.expires_at, column.record_key]
    where   = "expires_at IS NOT NULL"
  }
  check {
    expr = "(length(engine_id) BETWEEN 1 AND 64 AND substr(engine_id,1,1) GLOB '[a-z]' AND engine_id NOT GLOB '*[^a-z0-9.-]*')"
  }
  check {
    expr = "(length(namespace) BETWEEN 1 AND 255 AND substr(namespace,1,1) GLOB '[a-z]' AND namespace NOT GLOB '*[^a-z0-9_/-]*' AND namespace NOT GLOB '*/[^a-z]*' AND namespace NOT GLOB '*/' AND namespace NOT GLOB '//*')"
  }
  check {
    expr = "(length(scope_type) BETWEEN 1 AND 32 AND substr(scope_type,1,1) GLOB '[a-z]' AND scope_type NOT GLOB '*[^a-z0-9_-]*')"
  }
  check {
    expr = "(length(scope_id) BETWEEN 1 AND 256)"
  }
  check {
    expr = "(length(record_key) BETWEEN 1 AND 256)"
  }
  check {
    expr = "(json_valid(payload) AND json_type(payload)='object')"
  }
  check {
    expr = "(payload_version>0)"
  }
  check {
    expr = "(json_valid(index_data) AND json_type(index_data)='object')"
  }
  check {
    expr = "(revision>0)"
  }
}
