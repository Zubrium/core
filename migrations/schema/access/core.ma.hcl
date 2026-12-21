table "access_bootstrap" {
  schema = schema.core
  column "singleton" {
    null    = false
    type    = bool
    default = 1
  }
  column "user_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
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

table "access_credentials" {
  schema = schema.core
  column "id" {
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
  column "secret_hash" {
    null = false
    type = varbinary(32)
  }
  column "expires_at" {
    null = true
    type = datetime(6)
  }
  column "revoked_at" {
    null = true
    type = datetime(6)
  }
  column "created_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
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

table "access_grants" {
  schema = schema.core
  column "user_id" {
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
  column "access_level" {
    null = false
    type = smallint
  }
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

table "access_groups" {
  schema = schema.core
  column "group_key" {
    null    = false
    type    = varchar(64)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "active" {
    null    = false
    type    = bool
    default = 0
  }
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

table "access_sessions" {
  schema = schema.core
  column "id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "credential_id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "token_hash" {
    null = false
    type = varbinary(32)
  }
  column "created_at" {
    null = false
    type = datetime(6)
  }
  column "last_seen_at" {
    null = false
    type = datetime(6)
  }
  column "idle_expires_at" {
    null = false
    type = datetime(6)
  }
  column "absolute_expires_at" {
    null = false
    type = datetime(6)
  }
  column "revoked_at" {
    null = true
    type = datetime(6)
  }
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

table "access_users" {
  schema = schema.core
  column "id" {
    null    = false
    type    = char(36)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "name" {
    null = false
    type = varchar(200)
  }
  column "active" {
    null    = false
    type    = bool
    default = 1
  }
  column "can_manage_administrators" {
    null    = false
    type    = bool
    default = 0
  }
  column "access_epoch" {
    null    = false
    type    = bigint
    default = 1
  }
  column "created_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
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
