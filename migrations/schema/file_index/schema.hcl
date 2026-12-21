table "members" {
  column "set_id" {
    null = "false"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  column "object_id" {
    null = "false"
    postgres {
      type = "uuid"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "char(36)"
    }
  }
  postgres {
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
  sqlite {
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
  mariadb {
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
}
table "sets" {
  column "id" {
    postgres {
      null = "false"
      type = "uuid"
    }
    sqlite {
      null = "true"
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      null    = "false"
      type    = "char(36)"
    }
  }
  column "namespace" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(255)"
    }
  }
  column "name" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "varchar(200)"
    }
  }
  column "management_group" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(64)"
    }
  }
  column "revision" {
    default = "1"
    null    = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "created_at" {
    null = "false"
    postgres {
      default = "sql(\"now()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  column "updated_at" {
    null = "false"
    postgres {
      default = "sql(\"now()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  postgres {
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
      expr = "length(name) BETWEEN 1 AND 200 AND btrim(name) = name"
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
  sqlite {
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
  mariadb {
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
}
