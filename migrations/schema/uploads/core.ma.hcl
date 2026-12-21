table "uploads_requests" {
  schema = schema.core
  column "user_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "request_key" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "request_hash" {
    null = false
    type = varbinary(32)
  }
  column "object_id" {
    null    = true
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "state" {
    null    = false
    type    = varchar(32)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "updated_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  primary_key {
    columns = [column.user_id, column.request_key]
  }
  foreign_key "uploads_requests_ibfk_1" {
    columns     = [column.user_id]
    ref_columns = [table.access_users.column.id]
    on_update   = RESTRICT
    on_delete   = RESTRICT
  }
  foreign_key "uploads_requests_ibfk_2" {
    columns     = [column.object_id]
    ref_columns = [table.files_objects.column.id]
    on_update   = RESTRICT
    on_delete   = SET_NULL
  }
  index "object_id" {
    columns = [column.object_id]
  }
  index "requests_cleanup_idx" {
    columns = [column.state, column.updated_at]
  }
  check "uploads_requests_ck_01" {
    expr = "`request_key` is null or `request_key` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "uploads_requests_ck_02" {
    expr = "octet_length(`request_hash`) = 32"
  }
  check "uploads_requests_ck_03" {
    expr = "`state` in ('pending','ready','failed','deleted')"
  }
}

table "uploads_staged" {
  schema = schema.core
  column "id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "object_key" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "user_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "group_keys" {
    null = false
    type = longtext
  }
  column "size_bytes" {
    null = false
    type = bigint
  }
  column "sha256" {
    null = false
    type = varbinary(32)
  }
  column "state" {
    null    = false
    type    = varchar(32)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "updated_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "uploads_staged_ibfk_1" {
    columns     = [column.user_id]
    ref_columns = [table.access_users.column.id]
    on_update   = RESTRICT
    on_delete   = RESTRICT
  }
  index "object_key" {
    unique  = true
    columns = [column.object_key]
  }
  index "staged_cleanup_idx" {
    columns = [column.state, column.updated_at]
  }
  index "user_id" {
    columns = [column.user_id]
  }
  check "uploads_staged_ck_01" {
    expr = "`group_keys` is null or json_type(`group_keys`) = 'ARRAY'"
  }
  check "uploads_staged_ck_02" {
    expr = "`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "uploads_staged_ck_03" {
    expr = "`object_key` is null or `object_key` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "uploads_staged_ck_04" {
    expr = "json_length(`group_keys`) > 0"
  }
  check "uploads_staged_ck_05" {
    expr = "octet_length(`sha256`) = 32"
  }
  check "uploads_staged_ck_06" {
    expr = "`size_bytes` >= 0"
  }
  check "uploads_staged_ck_07" {
    expr = "`state` in ('pending','ready','deleting','failed')"
  }
}
