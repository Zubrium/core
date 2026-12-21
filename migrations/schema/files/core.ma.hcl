table "files_memberships" {
  schema = schema.core
  column "object_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "group_key" {
    null    = false
    type    = varchar(64)
    charset = "ascii"
    collate = "ascii_bin"
  }
  primary_key {
    columns = [column.object_id, column.group_key]
  }
  foreign_key "files_memberships_ibfk_1" {
    columns     = [column.object_id]
    ref_columns = [table.files_objects.column.id]
    on_update   = RESTRICT
    on_delete   = CASCADE
  }
  foreign_key "files_memberships_ibfk_2" {
    columns     = [column.group_key]
    ref_columns = [table.access_groups.column.group_key]
    on_update   = RESTRICT
    on_delete   = RESTRICT
  }
  index "memberships_group_cursor_idx" {
    columns = [column.group_key, column.object_id]
  }
}

table "files_objects" {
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
  column "metadata" {
    null = false
    type = longtext
  }
  column "content_type" {
    null = false
    type = varchar(255)
  }
  column "size_bytes" {
    null = false
    type = bigint
  }
  column "sha256" {
    null = true
    type = varbinary(32)
  }
  column "revision" {
    null    = false
    type    = bigint
    default = 1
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
  index "objects_pending_idx" {
    columns = [column.updated_at, column.id]
  }
  index "objects_ready_cursor_idx" {
    columns = [column.id]
  }
  index "object_key" {
    unique  = true
    columns = [column.object_key]
  }
  check "files_objects_ck_01" {
    expr = "`state` <> 'ready' or `sha256` is not null"
  }
  check "files_objects_ck_02" {
    expr = "`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "files_objects_ck_03" {
    expr = "`object_key` is null or `object_key` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "files_objects_ck_04" {
    expr = "octet_length(`content_type`) between 3 and 255"
  }
  check "files_objects_ck_05" {
    expr = "json_type(`metadata`) = 'OBJECT'"
  }
  check "files_objects_ck_06" {
    expr = "`revision` > 0"
  }
  check "files_objects_ck_07" {
    expr = "`sha256` is null or octet_length(`sha256`) = 32"
  }
  check "files_objects_ck_08" {
    expr = "`size_bytes` >= 0"
  }
  check "files_objects_ck_09" {
    expr = "`state` in ('pending','ready','deleting','failed')"
  }
}
