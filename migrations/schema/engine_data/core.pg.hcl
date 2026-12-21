# The revision sequence and its column default are managed in SQL history.
table "records" {
  schema = schema.engine_data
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
    type = jsonb
  }
  column "payload_version" {
    null = false
    type = integer
  }
  column "index_data" {
    null    = false
    type    = jsonb
    default = "{}"
  }
  column "revision" {
    null    = false
    type    = bigint
  }
  column "expires_at" {
    null = true
    type = timestamptz
  }
  column "created_at" {
    null    = false
    type    = timestamptz
    default = sql("now()")
  }
  column "updated_at" {
    null    = false
    type    = timestamptz
    default = sql("now()")
  }
  primary_key {
    columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.record_key]
  }
  index "records_expiry_idx" {
    columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.expires_at, column.record_key]
    where   = "(expires_at IS NOT NULL)"
  }
  index "records_indexes_gin_idx" {
    type = GIN
    on {
      column = column.index_data
      ops    = jsonb_path_ops
    }
  }
  check "records_engine_id_check" {
    expr = "(engine_id ~ '^[a-z][a-z0-9.-]{0,63}$'::text)"
  }
  check "records_index_data_check" {
    expr = "(jsonb_typeof(index_data) = 'object'::text)"
  }
  check "records_namespace_check" {
    expr = "((length(namespace) <= 255) AND (namespace ~ '^[a-z][a-z0-9_-]{0,63}(/[a-z][a-z0-9_-]{0,63})*$'::text))"
  }
  check "records_payload_check" {
    expr = "(jsonb_typeof(payload) = 'object'::text)"
  }
  check "records_payload_version_check" {
    expr = "(payload_version > 0)"
  }
  check "records_record_key_check" {
    expr = "((length(record_key) >= 1) AND (length(record_key) <= 256))"
  }
  check "records_revision_check" {
    expr = "(revision > 0)"
  }
  check "records_scope_id_check" {
    expr = "((length(scope_id) >= 1) AND (length(scope_id) <= 256))"
  }
  check "records_scope_type_check" {
    expr = "(scope_type ~ '^[a-z][a-z0-9_-]{0,31}$'::text)"
  }
}

schema "engine_data" {
}
