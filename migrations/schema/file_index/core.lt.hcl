table "file_index_sets" {
  schema = schema.main
  column "id" {
    null = true
    type = text
  }
  column "namespace" {
    null = false
    type = text
  }
  column "name" {
    null = false
    type = text
  }
  column "management_group" {
    null = false
    type = text
  }
  column "revision" {
    null    = false
    type    = integer
    default = 1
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
    columns = [column.id]
  }
  foreign_key "0" {
    columns     = [column.management_group]
    ref_columns = [table.access_groups.column.group_key]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "sqlite_autoindex_file_index_sets_2" {
    unique  = true
    columns = [column.namespace, column.name]
  }
  check {
    expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(namespace) BETWEEN 1 AND 64 AND substr(namespace,1,1) GLOB '[a-z]' AND namespace NOT GLOB '*[^a-z0-9-]*')"
  }
  check {
    expr = "(length(name) BETWEEN 1 AND 200 AND trim(name)=name)"
  }
  check {
    expr = "(revision>0)"
  }
}

table "file_index_members" {
  schema = schema.main
  column "set_id" {
    null = false
    type = text
  }
  column "object_id" {
    null = false
    type = text
  }
  primary_key {
    columns = [column.set_id, column.object_id]
  }
  foreign_key "0" {
    columns     = [column.object_id]
    ref_columns = [table.files_objects.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  foreign_key "1" {
    columns     = [column.set_id]
    ref_columns = [table.file_index_sets.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "members_object_lookup_idx" {
    columns = [column.object_id, column.set_id]
  }
}
