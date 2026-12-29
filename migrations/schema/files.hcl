table "memberships" {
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
  column "group_key" {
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
  postgres {
    primary_key {
      columns = [column.object_id, column.group_key]
    }
    foreign_key "memberships_group_key_fkey" {
      columns     = [column.group_key]
      ref_columns = [table.groups.column.group_key]
      on_update   = NO_ACTION
      on_delete   = NO_ACTION
    }
    foreign_key "memberships_object_id_fkey" {
      columns     = [column.object_id]
      ref_columns = [table.objects.column.id]
      on_update   = NO_ACTION
      on_delete   = CASCADE
    }
    index "memberships_group_cursor_idx" {
      columns = [column.group_key, column.object_id]
    }
  }
  sqlite {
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
  mariadb {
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
}
table "objects" {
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
  column "object_key" {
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
  column "metadata" {
    null = "false"
    postgres {
      type = "jsonb"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "content_type" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "varchar(255)"
    }
  }
  column "size_bytes" {
    null = "false"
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
  column "sha256" {
    null = "true"
    postgres {
      type = "bytea"
    }
    sqlite {
      type = "blob"
    }
    mariadb {
      type = "varbinary(32)"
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
  column "state" {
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
      type    = "varchar(32)"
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
  column "file_class" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(16)"
    }
  }
  postgres {
    check "files_objects_class" {
      expr = "file_class IN ('critical', 'rebuildable', 'ephemeral')"
    }
    primary_key {
      columns = [column.id]
    }
    index "objects_metadata_idx" {
      type = GIN
      on {
        column = column.metadata
        ops    = jsonb_path_ops
      }
    }
    index "objects_pending_idx" {
      columns = [column.updated_at, column.id]
      where   = "(state = ANY (ARRAY['pending'::text, 'deleting'::text, 'failed'::text]))"
    }
    index "objects_ready_cursor_idx" {
      columns = [column.id]
      where   = "(state = 'ready'::text)"
    }
    check "objects_check" {
      expr = "((state <> 'ready'::text) OR (sha256 IS NOT NULL))"
    }
    check "objects_content_type_check" {
      expr = "((length(content_type) >= 3) AND (length(content_type) <= 255))"
    }
    check "objects_metadata_check" {
      expr = "(jsonb_typeof(metadata) = 'object'::text)"
    }
    check "objects_revision_check" {
      expr = "(revision > 0)"
    }
    check "objects_sha256_check" {
      expr = "((sha256 IS NULL) OR (octet_length(sha256) = 32))"
    }
    check "objects_size_bytes_check" {
      expr = "(size_bytes >= 0)"
    }
    check "objects_state_check" {
      expr = "(state = ANY (ARRAY['pending'::text, 'ready'::text, 'deleting'::text, 'failed'::text]))"
    }
    unique "objects_object_key_key" {
      columns = [column.object_key]
    }
  }
  sqlite {
    check "files_objects_class" {
      expr = "file_class IN ('critical', 'rebuildable', 'ephemeral')"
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
  mariadb {
    check "files_objects_class" {
      expr = "file_class IN ('critical', 'rebuildable', 'ephemeral')"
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
}

table "block_manifests" {
  column "object_id" {
    null = "false"
    postgres { type = "uuid" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "char(36)"
    }
  }
  column "block_bytes" {
    null = "false"
    postgres { type = "integer" }
    sqlite { type = "integer" }
    mariadb { type = "int" }
  }
  column "hashes" {
    null = "false"
    postgres { type = "bytea" }
    sqlite { type = "blob" }
    mariadb { type = "longblob" }
  }
  postgres {
    primary_key { columns = [column.object_id] }
    foreign_key "block_manifests_object_fkey" {
      columns = [column.object_id]
      ref_columns = [table.objects.column.id]
      on_delete = CASCADE
    }
    check "block_manifests_size" { expr = "((block_bytes >= 1) AND (block_bytes <= 4194304)) AND ((octet_length(hashes) % 32) = 0) AND (octet_length(hashes) <= 33554432)" }
  }
  sqlite {
    primary_key { columns = [column.object_id] }
    foreign_key "block_manifests_object_fkey" {
      columns = [column.object_id]
      ref_columns = [table.files_objects.column.id]
      on_delete = CASCADE
    }
    check "block_manifests_size" { expr = "block_bytes BETWEEN 1 AND 4194304 AND length(hashes) % 32 = 0 AND length(hashes) <= 33554432" }
  }
  mariadb {
    primary_key { columns = [column.object_id] }
    foreign_key "block_manifests_object_fkey" {
      columns = [column.object_id]
      ref_columns = [table.files_objects.column.id]
      on_update = RESTRICT
      on_delete = CASCADE
    }
    check "block_manifests_size" { expr = "block_bytes BETWEEN 1 AND 4194304 AND octet_length(hashes) % 32 = 0 AND octet_length(hashes) <= 33554432" }
  }
}

table "replica_targets" {
  column "object_id" {
    null = "false"
    postgres { type = "uuid" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "char(36)"
    }
  }
  column "target_id" {
    null = "false"
    postgres { type = "text" }
    sqlite { type = "text" }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type = "varchar(64)"
    }
  }
  column "confirmed" {
    null = "false"
    postgres { type = "boolean" }
    sqlite { type = "integer" }
    mariadb { type = "boolean" }
  }
  column "generation" {
    null = "false"
    postgres { type = "bigint" }
    sqlite { type = "integer" }
    mariadb { type = "bigint" }
  }
  postgres {
    primary_key { columns = [column.object_id, column.target_id] }
    check "replica_targets_generation" { expr = "generation > 0" }
    foreign_key "replica_targets_object_fkey" {
      columns = [column.object_id]
      ref_columns = [table.objects.column.id]
      on_delete = CASCADE
    }
    check "replica_targets_id" { expr = "length(target_id) BETWEEN 1 AND 64" }
  }
  sqlite {
    primary_key { columns = [column.object_id, column.target_id] }
    check "replica_targets_generation" { expr = "generation > 0" }
    foreign_key "replica_targets_object_fkey" {
      columns = [column.object_id]
      ref_columns = [table.files_objects.column.id]
      on_delete = CASCADE
    }
    check "replica_targets_id" { expr = "length(target_id) BETWEEN 1 AND 64 AND confirmed IN (0,1)" }
  }
  mariadb {
    primary_key { columns = [column.object_id, column.target_id] }
    check "replica_targets_generation" { expr = "generation > 0" }
    foreign_key "replica_targets_object_fkey" {
      columns = [column.object_id]
      ref_columns = [table.files_objects.column.id]
      on_update = RESTRICT
      on_delete = CASCADE
    }
    check "replica_targets_id" { expr = "length(target_id) BETWEEN 1 AND 64 AND confirmed IN (0,1)" }
  }
}
