table "requests" {
  column "user_id" {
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
  column "request_key" {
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
  column "request_hash" {
    null = "false"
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
  column "object_id" {
    null = "true"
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
  postgres {
    primary_key {
      columns = [column.user_id, column.request_key]
    }
    index "requests_object_idx" {
      columns = [column.object_id]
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
  sqlite {
    primary_key {
      columns = [column.user_id, column.request_key]
    }
    index "requests_object_idx" {
      columns = [column.object_id]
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
  mariadb {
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
}
table "staged" {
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
  column "user_id" {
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
  column "group_keys" {
    null = "false"
    postgres {
      type = "sql(\"text[]\")"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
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
    null = "false"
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
  postgres {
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
  sqlite {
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
  mariadb {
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
}
