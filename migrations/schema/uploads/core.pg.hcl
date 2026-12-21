table "requests" {
  schema = schema.uploads
  column "user_id" {
    null = false
    type = uuid
  }
  column "request_key" {
    null = false
    type = uuid
  }
  column "request_hash" {
    null = false
    type = bytea
  }
  column "object_id" {
    null = true
    type = uuid
  }
  column "state" {
    null = false
    type = text
  }
  column "updated_at" {
    null    = false
    type    = timestamptz
    default = sql("now()")
  }
  primary_key {
    columns = [column.user_id, column.request_key]
  }
  foreign_key "requests_object_id_fkey" {
    columns     = [column.object_id]
    ref_columns = [table.objects.column.id]
    on_update   = NO_ACTION
    on_delete   = SET_NULL
  }
  foreign_key "requests_user_id_fkey" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "requests_cleanup_idx" {
    columns = [column.state, column.updated_at]
    where   = "(state = ANY (ARRAY['pending'::text, 'failed'::text]))"
  }
  check "requests_request_hash_check" {
    expr = "(octet_length(request_hash) = 32)"
  }
  check "requests_state_check" {
    expr = "(state = ANY (ARRAY['pending'::text, 'ready'::text, 'failed'::text, 'deleted'::text]))"
  }
}

table "staged" {
  schema = schema.uploads
  column "id" {
    null = false
    type = uuid
  }
  column "object_key" {
    null = false
    type = uuid
  }
  column "user_id" {
    null = false
    type = uuid
  }
  column "group_keys" {
    null = false
    type = sql("text[]")
  }
  column "size_bytes" {
    null = false
    type = bigint
  }
  column "sha256" {
    null = false
    type = bytea
  }
  column "state" {
    null = false
    type = text
  }
  column "updated_at" {
    null    = false
    type    = timestamptz
    default = sql("now()")
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "staged_user_id_fkey" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "staged_cleanup_idx" {
    columns = [column.state, column.updated_at]
  }
  check "staged_group_keys_check" {
    expr = "(cardinality(group_keys) > 0)"
  }
  check "staged_sha256_check" {
    expr = "(octet_length(sha256) = 32)"
  }
  check "staged_size_bytes_check" {
    expr = "(size_bytes >= 0)"
  }
  check "staged_state_check" {
    expr = "(state = ANY (ARRAY['pending'::text, 'ready'::text, 'deleting'::text, 'failed'::text]))"
  }
  unique "staged_object_key_key" {
    columns = [column.object_key]
  }
}

schema "uploads" {
}
