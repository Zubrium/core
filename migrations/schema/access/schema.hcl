table "bootstrap" {
  column "singleton" {
    postgres {
      default = "true"
      null    = "false"
      type    = "boolean"
    }
    sqlite {
      default = "1"
      null    = "true"
      type    = "integer"
    }
    mariadb {
      default = "1"
      null    = "false"
      type    = "bool"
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
  postgres {
    primary_key {
      columns = [column.singleton]
    }
    foreign_key "bootstrap_user_id_fkey" {
      columns     = [column.user_id]
      ref_columns = [table.users.column.id]
      on_update   = NO_ACTION
      on_delete   = NO_ACTION
    }
    check "bootstrap_singleton_check" {
      expr = "singleton"
    }
    unique "bootstrap_user_id_key" {
      columns = [column.user_id]
    }
  }
  sqlite {
    primary_key {
      columns = [column.singleton]
    }
    foreign_key "0" {
      columns     = [column.user_id]
      ref_columns = [table.access_users.column.id]
      on_update   = NO_ACTION
      on_delete   = NO_ACTION
    }
    index "sqlite_autoindex_access_bootstrap_1" {
      unique  = true
      columns = [column.user_id]
    }
    check {
      expr = "(singleton=1)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.singleton]
    }
    foreign_key "access_bootstrap_ibfk_1" {
      columns     = [column.user_id]
      ref_columns = [table.access_users.column.id]
      on_update   = RESTRICT
      on_delete   = RESTRICT
    }
    index "user_id" {
      unique  = true
      columns = [column.user_id]
    }
    check "access_bootstrap_ck_01" {
      expr = "`singleton` in (0,1)"
    }
    check "access_bootstrap_ck_02" {
      expr = "`singleton`"
    }
  }
}
table "credentials" {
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
  column "secret_hash" {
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
  column "expires_at" {
    null = "true"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "revoked_at" {
    null = "true"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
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
  postgres {
    primary_key {
      columns = [column.id]
    }
    foreign_key "credentials_user_id_fkey" {
      columns     = [column.user_id]
      ref_columns = [table.users.column.id]
      on_update   = NO_ACTION
      on_delete   = NO_ACTION
    }
    index "credentials_active_user_idx" {
      columns = [column.user_id]
      where   = "(revoked_at IS NULL)"
    }
    check "credentials_secret_hash_check" {
      expr = "(octet_length(secret_hash) = 32)"
    }
    unique "credentials_secret_hash_key" {
      columns = [column.secret_hash]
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
    index "sqlite_autoindex_access_credentials_2" {
      unique  = true
      columns = [column.secret_hash]
    }
    index "credentials_active_user_idx" {
      columns = [column.user_id]
      where   = "revoked_at IS NULL"
    }
    check {
      expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
    }
    check {
      expr = "(length(secret_hash)=32)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.id]
    }
    foreign_key "access_credentials_ibfk_1" {
      columns     = [column.user_id]
      ref_columns = [table.access_users.column.id]
      on_update   = RESTRICT
      on_delete   = RESTRICT
    }
    index "credentials_active_user_idx" {
      columns = [column.user_id]
    }
    index "secret_hash" {
      unique  = true
      columns = [column.secret_hash]
    }
    check "access_credentials_ck_01" {
      expr = "`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
    }
    check "access_credentials_ck_02" {
      expr = "octet_length(`secret_hash`) = 32"
    }
  }
}
table "grants" {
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
  column "access_level" {
    null = "false"
    postgres {
      type = "smallint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "smallint"
    }
  }
  postgres {
    primary_key {
      columns = [column.user_id, column.group_key]
    }
    foreign_key "grants_group_key_fkey" {
      columns     = [column.group_key]
      ref_columns = [table.groups.column.group_key]
      on_update   = NO_ACTION
      on_delete   = NO_ACTION
    }
    foreign_key "grants_user_id_fkey" {
      columns     = [column.user_id]
      ref_columns = [table.users.column.id]
      on_update   = NO_ACTION
      on_delete   = CASCADE
    }
    index "grants_group_lookup_idx" {
      columns = [column.group_key, column.user_id, column.access_level]
    }
    check "grants_access_level_check" {
      expr = "((access_level >= 0) AND (access_level <= 2))"
    }
  }
  sqlite {
    primary_key {
      columns = [column.user_id, column.group_key]
    }
    foreign_key "0" {
      columns     = [column.group_key]
      ref_columns = [table.access_groups.column.group_key]
      on_update   = NO_ACTION
      on_delete   = NO_ACTION
    }
    foreign_key "1" {
      columns     = [column.user_id]
      ref_columns = [table.access_users.column.id]
      on_update   = NO_ACTION
      on_delete   = CASCADE
    }
    index "grants_group_lookup_idx" {
      columns = [column.group_key, column.user_id, column.access_level]
    }
    check {
      expr = "(access_level BETWEEN 0 AND 2)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.user_id, column.group_key]
    }
    foreign_key "access_grants_ibfk_1" {
      columns     = [column.user_id]
      ref_columns = [table.access_users.column.id]
      on_update   = RESTRICT
      on_delete   = CASCADE
    }
    foreign_key "access_grants_ibfk_2" {
      columns     = [column.group_key]
      ref_columns = [table.access_groups.column.group_key]
      on_update   = RESTRICT
      on_delete   = RESTRICT
    }
    index "grants_group_lookup_idx" {
      columns = [column.group_key, column.user_id, column.access_level]
    }
    check "access_grants_ck_01" {
      expr = "`access_level` between 0 and 2"
    }
  }
}
table "groups" {
  column "group_key" {
    postgres {
      null = "false"
      type = "text"
    }
    sqlite {
      null = "true"
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      null    = "false"
      type    = "varchar(64)"
    }
  }
  column "active" {
    null = "false"
    postgres {
      default = "false"
      type    = "boolean"
    }
    sqlite {
      default = "0"
      type    = "integer"
    }
    mariadb {
      default = "0"
      type    = "bool"
    }
  }
  postgres {
    primary_key {
      columns = [column.group_key]
    }
    check "groups_group_key_check" {
      expr = "(group_key ~ '^[a-z][a-z0-9_-]{0,63}$'::text)"
    }
  }
  sqlite {
    primary_key {
      columns = [column.group_key]
    }
    check {
      expr = "(length(group_key) BETWEEN 1 AND 64 AND substr(group_key,1,1) GLOB '[a-z]' AND group_key NOT GLOB '*[^a-z0-9_-]*')"
    }
    check {
      expr = "(active IN (0,1))"
    }
  }
  mariadb {
    primary_key {
      columns = [column.group_key]
    }
    check "access_groups_ck_01" {
      expr = "`active` in (0,1)"
    }
    check "access_groups_ck_02" {
      expr = "`group_key` regexp '^[a-z][a-z0-9_-]{0,63}$'"
    }
  }
}
table "sessions" {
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
  column "credential_id" {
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
  column "token_hash" {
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
  column "created_at" {
    null = "false"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "last_seen_at" {
    null = "false"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "idle_expires_at" {
    null = "false"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "absolute_expires_at" {
    null = "false"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "revoked_at" {
    null = "true"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  postgres {
    primary_key {
      columns = [column.id]
    }
    foreign_key "sessions_credential_id_fkey" {
      columns     = [column.credential_id]
      ref_columns = [table.credentials.column.id]
      on_update   = NO_ACTION
      on_delete   = CASCADE
    }
    index "sessions_credential_idx" {
      columns = [column.credential_id]
    }
    index "sessions_expiry_idx" {
      columns = [column.idle_expires_at, column.absolute_expires_at]
      where   = "(revoked_at IS NULL)"
    }
    index "sessions_revoked_idx" {
      columns = [column.revoked_at]
      where   = "(revoked_at IS NOT NULL)"
    }
    check "sessions_check" {
      expr = "(created_at <= last_seen_at)"
    }
    check "sessions_check1" {
      expr = "(last_seen_at < absolute_expires_at)"
    }
    check "sessions_check2" {
      expr = "(idle_expires_at <= absolute_expires_at)"
    }
    check "sessions_check3" {
      expr = "(created_at < absolute_expires_at)"
    }
    check "sessions_token_hash_check" {
      expr = "(octet_length(token_hash) = 32)"
    }
    unique "sessions_token_hash_key" {
      columns = [column.token_hash]
    }
  }
  sqlite {
    primary_key {
      columns = [column.id]
    }
    foreign_key "0" {
      columns     = [column.credential_id]
      ref_columns = [table.access_credentials.column.id]
      on_update   = NO_ACTION
      on_delete   = CASCADE
    }
    index "sqlite_autoindex_access_sessions_2" {
      unique  = true
      columns = [column.token_hash]
    }
    index "sessions_credential_idx" {
      columns = [column.credential_id]
    }
    index "sessions_expiry_idx" {
      columns = [column.idle_expires_at, column.absolute_expires_at]
      where   = "revoked_at IS NULL"
    }
    index "sessions_revoked_idx" {
      columns = [column.revoked_at]
      where   = "revoked_at IS NOT NULL"
    }
    check {
      expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
    }
    check {
      expr = "(length(token_hash)=32)"
    }
    check {
      expr = "(created_at<=last_seen_at)"
    }
    check {
      expr = "(last_seen_at<absolute_expires_at)"
    }
    check {
      expr = "(idle_expires_at<=absolute_expires_at)"
    }
    check {
      expr = "(created_at<absolute_expires_at)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.id]
    }
    foreign_key "access_sessions_ibfk_1" {
      columns     = [column.credential_id]
      ref_columns = [table.access_credentials.column.id]
      on_update   = RESTRICT
      on_delete   = CASCADE
    }
    index "sessions_credential_idx" {
      columns = [column.credential_id]
    }
    index "sessions_expiry_idx" {
      columns = [column.idle_expires_at, column.absolute_expires_at]
    }
    index "sessions_revoked_idx" {
      columns = [column.revoked_at]
    }
    index "token_hash" {
      unique  = true
      columns = [column.token_hash]
    }
    check "access_sessions_ck_01" {
      expr = "`created_at` <= `last_seen_at`"
    }
    check "access_sessions_ck_02" {
      expr = "`last_seen_at` < `absolute_expires_at`"
    }
    check "access_sessions_ck_03" {
      expr = "`idle_expires_at` <= `absolute_expires_at`"
    }
    check "access_sessions_ck_04" {
      expr = "`created_at` < `absolute_expires_at`"
    }
    check "access_sessions_ck_05" {
      expr = "`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
    }
    check "access_sessions_ck_06" {
      expr = "octet_length(`token_hash`) = 32"
    }
  }
}
table "users" {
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
  column "active" {
    null = "false"
    postgres {
      default = "true"
      type    = "boolean"
    }
    sqlite {
      default = "1"
      type    = "integer"
    }
    mariadb {
      default = "1"
      type    = "bool"
    }
  }
  column "can_manage_administrators" {
    null = "false"
    postgres {
      default = "false"
      type    = "boolean"
    }
    sqlite {
      default = "0"
      type    = "integer"
    }
    mariadb {
      default = "0"
      type    = "bool"
    }
  }
  column "access_epoch" {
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
  postgres {
    primary_key {
      columns = [column.id]
    }
    check "users_access_epoch_check" {
      expr = "(access_epoch > 0)"
    }
    check "users_name_check" {
      expr = "length(name) BETWEEN 1 AND 200 AND btrim(name) = name"
    }
  }
  sqlite {
    primary_key {
      columns = [column.id]
    }
    check {
      expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
    }
    check {
      expr = "(length(name) BETWEEN 1 AND 200 AND trim(name)=name)"
    }
    check {
      expr = "(active IN (0,1))"
    }
    check {
      expr = "(can_manage_administrators IN (0,1))"
    }
    check {
      expr = "(access_epoch>0)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.id]
    }
    check "access_users_ck_01" {
      expr = "`access_epoch` > 0"
    }
    check "access_users_ck_02" {
      expr = "`active` in (0,1)"
    }
    check "access_users_ck_03" {
      expr = "`can_manage_administrators` in (0,1)"
    }
    check "access_users_ck_04" {
      expr = "`id` is null or `id` regexp '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'"
    }
    check "access_users_ck_05" {
      expr = "octet_length(`name`) between 1 and 200 and trim(`name`) = `name`"
    }
  }
}
