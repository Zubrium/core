table "members" {
  schema = schema.file_index
  column "set_id" {
    null = false
    type = uuid
  }
  column "object_id" {
    null = false
    type = uuid
  }
  primary_key {
    columns = [column.set_id, column.object_id]
  }
  foreign_key "members_object_id_fkey" {
    columns     = [column.object_id]
    ref_columns = [table.objects.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  foreign_key "members_set_id_fkey" {
    columns     = [column.set_id]
    ref_columns = [table.sets.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "members_object_lookup_idx" {
    columns = [column.object_id, column.set_id]
  }
}

table "sets" {
  schema = schema.file_index
  column "id" {
    null = false
    type = uuid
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
    type    = bigint
    default = 1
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
    columns = [column.id]
  }
  foreign_key "sets_management_group_fkey" {
    columns     = [column.management_group]
    ref_columns = [table.groups.column.group_key]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  check "sets_name_check" {
    expr = "(((length(name) >= 1) AND (length(name) <= 200)) AND (btrim(name) = name))"
  }
  check "sets_namespace_check" {
    expr = "(namespace ~ '^[a-z][a-z0-9-]{0,63}$'::text)"
  }
  check "sets_revision_check" {
    expr = "(revision > 0)"
  }
  unique "sets_namespace_name_key" {
    columns = [column.namespace, column.name]
  }
}

schema "file_index" {
}
