table "file_index_members" {
  schema = schema.core
  column "set_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "object_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  primary_key {
    columns = [column.set_id, column.object_id]
  }
  foreign_key "file_index_members_ibfk_1" {
    columns     = [column.set_id]
    ref_columns = [table.file_index_sets.column.id]
    on_update   = RESTRICT
    on_delete   = CASCADE
  }
  foreign_key "file_index_members_ibfk_2" {
    columns     = [column.object_id]
    ref_columns = [table.files_objects.column.id]
    on_update   = RESTRICT
    on_delete   = CASCADE
  }
  index "members_object_lookup_idx" {
    columns = [column.object_id, column.set_id]
  }
}

table "file_index_sets" {
  schema = schema.core
  column "id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "namespace" {
    null    = false
    type    = varchar(255)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "name" {
    null = false
    type = varchar(200)
  }
  column "management_group" {
    null    = false
    type    = varchar(64)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "revision" {
    null    = false
    type    = bigint
    default = 1
  }
  column "created_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  column "updated_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "file_index_sets_ibfk_1" {
    columns     = [column.management_group]
    ref_columns = [table.access_groups.column.group_key]
    on_update   = RESTRICT
    on_delete   = RESTRICT
  }
  index "management_group" {
    columns = [column.management_group]
  }
  index "namespace" {
    unique  = true
    columns = [column.namespace, column.name]
  }
  check "file_index_sets_ck_01" {
    expr = "`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
  }
  check "file_index_sets_ck_02" {
    expr = "octet_length(`name`) between 1 and 200 and trim(`name`) = `name`"
  }
  check "file_index_sets_ck_03" {
    expr = "`namespace` regexp '^[a-z][a-z0-9-]{0,63}$'"
  }
  check "file_index_sets_ck_04" {
    expr = "`revision` > 0"
  }
}
