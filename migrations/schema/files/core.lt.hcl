table "files_objects" {
  schema = schema.main
  column "id" {
    null = true
    type = text
  }
  column "object_key" {
    null = false
    type = text
  }
  column "metadata" {
    null = false
    type = text
  }
  column "content_type" {
    null = false
    type = text
  }
  column "size_bytes" {
    null = false
    type = integer
  }
  column "sha256" {
    null = true
    type = blob
  }
  column "revision" {
    null    = false
    type    = integer
    default = 1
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
  index "sqlite_autoindex_files_objects_2" {
    unique  = true
    columns = [column.object_key]
  }
  index "objects_pending_idx" {
    columns = [column.updated_at, column.id]
    where   = "state IN ('pending','deleting','failed')"
  }
  index "objects_ready_cursor_idx" {
    columns = [column.id]
    where   = "state='ready'"
  }
  check {
    expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(object_key)=36 AND length(replace(object_key,'-',''))=32 AND substr(object_key,9,1)='-' AND substr(object_key,14,1)='-' AND substr(object_key,19,1)='-' AND substr(object_key,24,1)='-' AND object_key NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(json_valid(metadata) AND json_type(metadata)='object')"
  }
  check {
    expr = "(length(content_type) BETWEEN 3 AND 255)"
  }
  check {
    expr = "(size_bytes>=0)"
  }
  check {
    expr = "(sha256 IS NULL OR length(sha256)=32)"
  }
  check {
    expr = "(revision>0)"
  }
  check {
    expr = "(state IN ('pending','ready','deleting','failed'))"
  }
  check {
    expr = "(state<>'ready' OR sha256 IS NOT NULL)"
  }
}

table "files_memberships" {
  schema = schema.main
  column "object_id" {
    null = false
    type = text
  }
  column "group_key" {
    null = false
    type = text
  }
  primary_key {
    columns = [column.object_id, column.group_key]
  }
  foreign_key "0" {
    columns     = [column.group_key]
    ref_columns = [table.access_groups.column.group_key]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  foreign_key "1" {
    columns     = [column.object_id]
    ref_columns = [table.files_objects.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "memberships_group_cursor_idx" {
    columns = [column.group_key, column.object_id]
  }
}
