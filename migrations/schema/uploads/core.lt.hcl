table "uploads_requests" {
  schema = schema.main
  column "user_id" {
    null = false
    type = text
  }
  column "request_key" {
    null = false
    type = text
  }
  column "request_hash" {
    null = false
    type = blob
  }
  column "object_id" {
    null = true
    type = text
  }
  column "state" {
    null = false
    type = text
  }
  column "updated_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  primary_key {
    columns = [column.user_id, column.request_key]
  }
  foreign_key "0" {
    columns     = [column.object_id]
    ref_columns = [table.files_objects.column.id]
    on_update   = NO_ACTION
    on_delete   = SET_NULL
  }
  foreign_key "1" {
    columns     = [column.user_id]
    ref_columns = [table.access_users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "requests_cleanup_idx" {
    columns = [column.state, column.updated_at]
    where   = "state IN ('pending','failed')"
  }
  check {
    expr = "(length(request_key)=36 AND length(replace(request_key,'-',''))=32 AND substr(request_key,9,1)='-' AND substr(request_key,14,1)='-' AND substr(request_key,19,1)='-' AND substr(request_key,24,1)='-' AND request_key NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(request_hash)=32)"
  }
  check {
    expr = "(state IN ('pending','ready','failed','deleted'))"
  }
}

table "uploads_staged" {
  schema = schema.main
  column "id" {
    null = true
    type = text
  }
  column "object_key" {
    null = false
    type = text
  }
  column "user_id" {
    null = false
    type = text
  }
  column "group_keys" {
    null = false
    type = text
  }
  column "size_bytes" {
    null = false
    type = integer
  }
  column "sha256" {
    null = false
    type = blob
  }
  column "state" {
    null = false
    type = text
  }
  column "updated_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "0" {
    columns     = [column.user_id]
    ref_columns = [table.access_users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "sqlite_autoindex_uploads_staged_2" {
    unique  = true
    columns = [column.object_key]
  }
  index "staged_cleanup_idx" {
    columns = [column.state, column.updated_at]
  }
  check {
    expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(object_key)=36 AND length(replace(object_key,'-',''))=32 AND substr(object_key,9,1)='-' AND substr(object_key,14,1)='-' AND substr(object_key,19,1)='-' AND substr(object_key,24,1)='-' AND object_key NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(json_valid(group_keys) AND json_type(group_keys)='array' AND json_array_length(group_keys)>0)"
  }
  check {
    expr = "(size_bytes>=0)"
  }
  check {
    expr = "(length(sha256)=32)"
  }
  check {
    expr = "(state IN ('pending','ready','deleting','failed'))"
  }
}
